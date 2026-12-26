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

-- Reject invalid fragment state changes before they are stored. Terminal
-- fragments cannot change state, and a Running fragment cannot return to Started.
-- Other transitions remain valid, including a reset to Pending.
CREATE OR REPLACE FUNCTION validate_query_fragment_state_transition_fn()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN

    IF OLD.current_state IN ('Completed', 'Stopped', 'Failed') THEN
        RAISE EXCEPTION
            'Invalid query_fragment state transition: cannot leave a terminal state';
    ELSIF OLD.current_state = 'Running' AND NEW.current_state = 'Started' THEN
        RAISE EXCEPTION
            'Invalid query_fragment state transition: cannot go from Running back to Started';
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER validate_query_fragment_state_transition
    BEFORE UPDATE OF current_state
    ON "query_fragment"
    FOR EACH ROW
    WHEN (NEW.current_state IS DISTINCT FROM OLD.current_state)
    EXECUTE FUNCTION validate_query_fragment_state_transition_fn();

-- Recalculate a query after one of its fragments changes state. The first
-- matching state rule wins; if none matches, the query keeps its current state.
-- Copy the earliest start and latest stop timestamps once the derived state
-- permits them. Preserve an existing error; otherwise use the earliest failed
-- fragment that has an error.
CREATE OR REPLACE FUNCTION derive_query_state_on_query_fragment_update_fn()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    -- Serialize state derivation for fragments of the same query. This is a
    -- separate statement intentionally: after waiting for a concurrent
    -- derivation at READ COMMITTED, the UPDATE below receives a fresh snapshot
    -- containing the fragment changes committed by the previous transaction.
    PERFORM 1
    FROM "query"
    WHERE id = NEW.query_id
    FOR NO KEY UPDATE;

UPDATE "query" AS q
SET state = COALESCE(
        CASE
            WHEN EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state = 'Failed'
            )
                THEN 'Failed'

            WHEN EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state = 'Pending'
            )
                THEN 'Pending'

            WHEN NOT EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state != 'Completed'
            )
                THEN 'Completed'

            WHEN NOT EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state NOT IN ('Completed', 'Stopped')
            )
                THEN 'Stopped'

            WHEN NOT EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state NOT IN ('Running', 'Completed')
            )
                THEN 'Running'

            WHEN NOT EXISTS (
                SELECT 1
                FROM query_fragment
                WHERE query_id = NEW.query_id
                  AND current_state NOT IN ('Started', 'Running', 'Completed')
            )
                THEN 'Started'

            ELSE NULL
            END,
        q.state
            )
WHERE q.id = NEW.query_id;

UPDATE "query" AS q
SET
    start_timestamp = CASE
                          WHEN q.state IN ('Running', 'Completed', 'Stopped', 'Failed')
                              THEN COALESCE(
                                  (
                                      SELECT MIN(start_timestamp)
                                      FROM query_fragment
                                      WHERE query_id = NEW.query_id
                                  ),
                                  q.start_timestamp
                                   )
                          ELSE q.start_timestamp
        END,
    stop_timestamp = CASE
                         WHEN q.state IN ('Completed', 'Stopped', 'Failed')
                             THEN COALESCE(
                                 (
                                     SELECT MAX(stop_timestamp)
                                     FROM query_fragment
                                     WHERE query_id = NEW.query_id
                                 ),
                                 q.stop_timestamp
                                  )
                         ELSE q.stop_timestamp
        END
WHERE q.id = NEW.query_id;

UPDATE "query" AS q
SET error = (
    SELECT jsonb_build_object(
                   'host_addr', f.host_addr,
                   'error', f.error
           )
    FROM query_fragment AS f
    WHERE f.query_id = NEW.query_id
      AND f.current_state = 'Failed'
      AND f.error IS NOT NULL
    ORDER BY f.stop_timestamp, f.id
    LIMIT 1
    )
WHERE q.id = NEW.query_id
  AND q.state = 'Failed'
  AND q.error IS NULL;

RETURN NEW;
END;
$$;

CREATE TRIGGER derive_query_state_on_query_fragment_update
    AFTER UPDATE OF current_state
    ON "query_fragment"
    FOR EACH ROW
    WHEN (NEW.current_state IS DISTINCT FROM OLD.current_state)
    EXECUTE FUNCTION derive_query_state_on_query_fragment_update_fn();

-- When a query first enters Failed, request that every non-terminal fragment
-- stop. Their current states remain unchanged until the workers report back.
CREATE OR REPLACE FUNCTION cascade_query_failed_to_query_fragments_fn()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
UPDATE query_fragment
SET desired_state = 'Stopped'
WHERE query_id = NEW.id
  AND current_state NOT IN ('Completed', 'Stopped', 'Failed');

RETURN NEW;
END;
$$;

CREATE TRIGGER cascade_query_failed_to_query_fragments
    AFTER UPDATE OF state
    ON "query"
    FOR EACH ROW
    WHEN (
    NEW.state = 'Failed'
    AND OLD.state != 'Failed'
    )
    EXECUTE FUNCTION cascade_query_failed_to_query_fragments_fn();

-- When a worker is marked Removed, fail its non-terminal fragments with a stop
-- timestamp and a Transport error. Each fragment state change then derives its
-- parent query's state through the trigger above.
CREATE OR REPLACE FUNCTION cascade_worker_removed_to_query_fragments_fn()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
UPDATE query_fragment
SET
    current_state = 'Failed',
    stop_timestamp = CURRENT_TIMESTAMP,
    error = jsonb_build_object(
            'Transport',
            jsonb_build_object('msg', 'worker removed')
            )
WHERE host_addr = NEW.host_addr
  AND current_state NOT IN ('Completed', 'Stopped', 'Failed');

RETURN NEW;
END;
$$;

CREATE TRIGGER cascade_worker_removed_to_query_fragments
    AFTER UPDATE OF desired_state
    ON "worker"
    FOR EACH ROW
    WHEN (
    NEW.desired_state = 'Removed'
    AND OLD.desired_state != 'Removed'
    )
    EXECUTE FUNCTION cascade_worker_removed_to_query_fragments_fn();

-- Delete a dropped query when no fragment remains active. This runs when the
-- query is marked dropped and after fragment state changes update its state;
-- a Failed query can still have active fragments, so state alone is insufficient.
-- Foreign-key cascades remove its fragments, associations, and owned sources
-- and sinks.
CREATE OR REPLACE FUNCTION delete_dropped_query_on_termination_fn()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.dropped AND NOT EXISTS (
        SELECT 1
        FROM query_fragment
        WHERE query_id = NEW.id
          AND current_state NOT IN ('Completed', 'Stopped', 'Failed')
    ) THEN
        DELETE FROM "query" WHERE id = NEW.id;
    END IF;

    RETURN NEW;
END;
$$;

CREATE TRIGGER delete_dropped_query_on_termination
    AFTER UPDATE OF state, dropped
    ON "query"
    FOR EACH ROW
    EXECUTE FUNCTION delete_dropped_query_on_termination_fn();
