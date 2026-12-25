--  Licensed under the Apache License, Version 2.0 (the "License");
--  you may not use this file except in compliance with the License.
--  You may obtain a copy of the License at
--
--      https://www.apache.org/licenses/LICENSE-2.0
--
--  Unless required by applicable law or agreed to in writing, software
--  distributed under the License is distributed on an "AS IS" BASIS,
--  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
--  See the License for the specific language governing permissions and
--  limitations under the License.

-- Rejects a change out of a terminal state (Completed, Stopped, Failed), and a change from Running back to Started.
-- Every other change is legal, and a move back to Pending lets the application reset a fragment.
-- The CHECK constraint on the column rejects any value that is not a state name.
-- Restarting a query creates new fragments because terminal fragments cannot run again.
--
-- These states record the last observation of a worker,
-- and a fragment short enough to finish between two observations is never observed running.
-- If the reply to a fragment's start was lost, the fragment is still Pending when it is first observed running or completed.
--
-- Each state name here mirrors the model's state enums
-- (the CHECK constraints on the state columns list the same values).
-- Keep them in sync when adding or renaming a state.
CREATE TRIGGER IF NOT EXISTS validate_query_fragment_state_transition
    BEFORE UPDATE OF current_state
    ON query_fragment
    WHEN NEW.current_state != OLD.current_state
BEGIN
    SELECT CASE
        WHEN OLD.current_state IN ('Completed', 'Stopped', 'Failed') THEN
            RAISE(ABORT, 'Invalid query_fragment state transition: cannot leave a terminal state')
        WHEN OLD.current_state = 'Running' AND NEW.current_state = 'Started' THEN
            RAISE(ABORT, 'Invalid query_fragment state transition: cannot go from Running back to Started')
    END;
END;

-- Derives a query's state, its start and stop timestamps, and its error from its query_fragments.
CREATE TRIGGER IF NOT EXISTS derive_query_state_on_query_fragment_update
    AFTER UPDATE OF current_state ON query_fragment
    WHEN NEW.current_state != OLD.current_state
BEGIN
    -- The first matching row wins, and the query keeps its state when no row matches:
    --   any Failed                            Failed
    --   any Pending                           Pending
    --   all Completed                         Completed
    --   all in {Completed, Stopped}           Stopped
    --   all in {Running, Completed}           Running
    --   all in {Started, Running, Completed}  Started
    -- For example, {Running, Stopped} matches no row.
    -- MAX over a condition is true when any query_fragment meets it, and MIN when every query_fragment does.
    -- Write the state even when it stays the same so a pending drop can complete.
    -- For example, `[Failed, Running] -> [Failed, Stopped]` leaves the query in `Failed`.
    UPDATE query
    SET state = COALESCE(
        (SELECT CASE
            WHEN MAX(current_state = 'Failed') THEN 'Failed'
            WHEN MAX(current_state = 'Pending') THEN 'Pending'
            WHEN MIN(current_state = 'Completed') THEN 'Completed'
            WHEN MIN(current_state IN ('Completed', 'Stopped')) THEN 'Stopped'
            WHEN MIN(current_state IN ('Running', 'Completed')) THEN 'Running'
            WHEN MIN(current_state IN ('Started', 'Running', 'Completed')) THEN 'Started'
        END
        FROM query_fragment
        WHERE query_id = NEW.query_id),
        state
    )
    WHERE id = NEW.query_id;

    -- A timestamp is copied only once the new state can have it,
    -- so a Started query gets no start_timestamp while one of its query_fragments is already Running.
    -- Keep the first error that the catalog receives, even if a later report has an earlier timestamp.
    UPDATE query SET
        start_timestamp = COALESCE(
            CASE WHEN state IN ('Running', 'Completed', 'Stopped', 'Failed') THEN
                (SELECT MIN(start_timestamp) FROM query_fragment WHERE query_id = NEW.query_id)
            END,
            start_timestamp
        ),
        stop_timestamp = COALESCE(
            CASE WHEN state IN ('Completed', 'Stopped', 'Failed') THEN
                (SELECT MAX(stop_timestamp) FROM query_fragment WHERE query_id = NEW.query_id)
            END,
            stop_timestamp
        ),
        error = COALESCE(
            error,
            CASE WHEN NEW.current_state = 'Failed' THEN
                json_object('host_addr', NEW.host_addr, 'error', json(NEW.error))
            END
        )
    WHERE id = NEW.query_id;
END;

-- The name may already belong to another query while the old fragments are stopping.
CREATE TRIGGER IF NOT EXISTS preserve_query_drop
    BEFORE UPDATE OF desired_state ON query
    WHEN OLD.desired_state = 'Dropped' AND NEW.desired_state != 'Dropped'
BEGIN
    SELECT RAISE(ABORT, 'Cannot restart a dropped query');
END;

-- A new placement deletes the old fragments before clearing the stop mode.
CREATE TRIGGER IF NOT EXISTS preserve_query_stop_mode
    BEFORE UPDATE OF stop_mode ON query
    WHEN OLD.stop_mode IS NOT NULL
    AND (NEW.stop_mode IS NULL OR (OLD.stop_mode = 'Hard' AND NEW.stop_mode = 'Graceful'))
    AND EXISTS (SELECT 1 FROM query_fragment WHERE query_id = OLD.id)
BEGIN
    SELECT RAISE(ABORT, 'Cannot weaken a stop within a placement');
END;

-- Restoring the query's desired state to Completed must leave the old fragments stopped.
CREATE TRIGGER IF NOT EXISTS cascade_query_stop_to_query_fragments
    AFTER UPDATE OF desired_state ON query
    WHEN NEW.desired_state IN ('Stopped', 'Dropped') AND NEW.desired_state != OLD.desired_state
BEGIN
    UPDATE query_fragment
    SET desired_state = 'Stopped'
    WHERE query_id = NEW.id;
END;

-- A failure ends this placement without changing whether the user requested a stop.
CREATE TRIGGER IF NOT EXISTS cascade_query_failed_to_query_fragments
    AFTER UPDATE OF state ON query
    WHEN NEW.state = 'Failed' AND OLD.state != 'Failed'
BEGIN
    UPDATE query SET stop_mode = 'Hard' WHERE id = NEW.id;

    UPDATE query_fragment
    SET desired_state = 'Stopped'
    WHERE query_id = NEW.id
    AND current_state NOT IN ('Completed', 'Stopped', 'Failed');
END;

-- Loss alone leaves the query running, but a sink that has begun to flush can wait forever.
CREATE TRIGGER IF NOT EXISTS escalate_query_stop_on_worker_loss
    AFTER UPDATE OF current_state ON worker
    WHEN NEW.current_state IN ('Unreachable', 'Removed') AND NEW.current_state != OLD.current_state
BEGIN
    UPDATE query SET stop_mode = 'Hard'
    WHERE stop_mode = 'Graceful' AND id IN (
        SELECT query_id FROM query_fragment
        WHERE host_addr = NEW.host_addr
        AND current_state NOT IN ('Completed', 'Stopped', 'Failed')
    );
END;

-- When a worker is marked for removal,
-- every non-terminal query_fragment on that host is unrecoverable, so mark them Failed.
-- The derive trigger above then propagates the failure to the owning queries.
-- stop_timestamp and error are set together with current_state,
-- because the CHECK constraints on query_fragment require both for a Failed row.
CREATE TRIGGER IF NOT EXISTS cascade_worker_removed_to_query_fragments
    AFTER UPDATE OF desired_state ON worker
    WHEN NEW.desired_state = 'Removed' AND OLD.desired_state != 'Removed'
BEGIN
    UPDATE query_fragment
    SET current_state = 'Failed',
        -- SQLite has no datetime type, and sea-orm stores DateTime<Utc> values as ISO-8601 text.
        -- The trigger writes the same encoding, so the MIN/MAX text comparison in the derive trigger stays chronological.
        -- NOTE: CURRENT_TIMESTAMP does not compare correctly against the application's timestamps:
        -- `2026-02-04 18:58:35` sorts before `2026-02-04T18:58:34+00:00`, because a space sorts before `T`.
        stop_timestamp = strftime('%Y-%m-%dT%H:%M:%f', 'now') || '+00:00',
        -- The serde encoding of the model's Transport fragment error.
        error = json_object('Transport', json_object('msg', 'worker removed'))
    WHERE host_addr = NEW.host_addr
    AND current_state NOT IN ('Completed', 'Stopped', 'Failed');
END;

-- DROP can arrive before or after the last fragment terminates, so either update can complete the deletion.
CREATE TRIGGER IF NOT EXISTS delete_dropped_query_on_termination
    AFTER UPDATE OF state, desired_state ON query
    WHEN NEW.desired_state = 'Dropped'
    AND NOT EXISTS (
        SELECT 1 FROM query_fragment
        WHERE query_id = NEW.id
        AND current_state NOT IN ('Completed', 'Stopped', 'Failed')
    )
BEGIN
    DELETE FROM query WHERE id = NEW.id;
END;

-- Deleting a query also deletes its connectors through the foreign key, so each connector must keep its original owner.
CREATE TRIGGER IF NOT EXISTS preserve_source_owner
    BEFORE UPDATE OF query_id ON physical_source
    WHEN OLD.query_id IS NOT NULL AND NEW.query_id IS NOT OLD.query_id
BEGIN
    SELECT RAISE(ABORT, 'Cannot change the owner of a physical source');
END;

CREATE TRIGGER IF NOT EXISTS preserve_sink_owner
    BEFORE UPDATE OF query_id ON sink
    WHEN OLD.query_id IS NOT NULL AND NEW.query_id IS NOT OLD.query_id
BEGIN
    SELECT RAISE(ABORT, 'Cannot change the owner of a sink');
END;
