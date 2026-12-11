/*
    Licensed under the Apache License, Version 2.0 (the "License");
    you may not use this file except in compliance with the License.
    You may obtain a copy of the License at

        https://www.apache.org/licenses/LICENSE-2.0

    Unless required by applicable law or agreed to in writing, software
    distributed under the License is distributed on an "AS IS" BASIS,
    WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
    See the License for the specific language governing permissions and
    limitations under the License.
*/

use anyhow::{Result, anyhow, bail};
use model::error::{CodedError, ErrorCode};
use model::identifier::QueryId;
use model::query::query_state::QueryState;
use model::query::{GetQuery, QueryWithFragments, StopQuery};
use model::request::Request;
use model::statement::{ParsedStatement, Statement, StatementResult, Until, Wait, Watched};
use std::fmt;
use std::time::Duration;
use thiserror::Error;

/// A query that stopped or failed while the caller waited for it to run or to complete.
#[derive(Error, Debug)]
#[error("query {} ended with state {} before it reached {expected}", .row.query.id, .row.query.state)]
pub struct EarlyTermination {
    pub row: QueryWithFragments,
    pub expected: QueryState,
}

/// The timeout of a wait passed before its condition held.
/// It holds the rows of the last read, so the caller can report their state or stop the queries.
/// A wait returns it with the code `QueryWaitTimeout`, and its message lists the queries that have not reached the condition:
/// `query 5 did not reach Running within 15s (state Pending)`, `queries 3, 7 did not terminate within 50ms`.
#[derive(Error, Debug)]
pub struct WaitTimeout {
    pub rows: Vec<QueryWithFragments>,
    pub until: Until,
    pub timeout: Duration,
}

impl WaitTimeout {
    /// Fails with this error when the wait expired.
    pub fn check(
        Wait { until, timeout }: Wait,
        Watched { rows, expired }: Watched,
    ) -> Result<Vec<QueryWithFragments>> {
        match timeout {
            Some(timeout) if expired => Err(anyhow!(Self {
                rows,
                until,
                timeout,
            })
            .context(CodedError::new(
                ErrorCode::QueryWaitTimeout,
                "the wait timed out",
            ))),
            _ => Ok(rows),
        }
    }
}

impl fmt::Display for WaitTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (goal, reached): (&str, fn(QueryState) -> bool) = match self.until {
            Until::Running => ("reach Running", |state| {
                state == QueryState::Running || state.is_terminal()
            }),
            Until::Terminated => ("terminate", |state| state.is_terminal()),
            Until::Fresh => ("report a fresh status", |_| false),
        };
        let waiting: Vec<_> = self
            .rows
            .iter()
            .filter(|row| !reached(row.query.state))
            .collect();
        let timeout = self.timeout;
        match waiting.as_slice() {
            [row] => write!(
                f,
                "query {} did not {goal} within {timeout:?} (state {})",
                row.query.id, row.query.state
            ),
            rows => {
                let ids: Vec<_> = rows.iter().map(|row| row.query.id.to_string()).collect();
                let ids = ids.join(", ");
                write!(f, "queries {ids} did not {goal} within {timeout:?}")
            }
        }
    }
}

/// The coordinator's API for code in the same process.
/// Clones share the request channel, and [`run`](crate::run) returns once the callers have dropped every clone.
///
/// ```ignore
/// let (sender, receiver) = async_channel::bounded(1024);
/// tokio::spawn(request_handler::run(db, Some(planner), launcher, receiver));
/// let client = Client::new(sender);
///
/// let StatementResult::Workers(workers) = client.send(Statement::Sql("SHOW WORKERS".into())).await? else {
///     bail!("SHOW WORKERS returned another result");
/// };
/// let created = client.create("SELECT value FROM demo INTO result".into()).await?;
/// let completed = client.await_completed(vec![created.query.id], Some(Duration::from_secs(30))).await?;
/// ```
///
/// The coordinator applies the SQL and typed statements of all clients one after another, each in one catalog transaction.
/// A failed statement leaves the catalog unchanged.
/// The reply shows the catalog after the statement, before any worker has acted on it:
/// a created query is `Pending`, and a stopped query is usually still `Running`.
/// The `await_*` methods wait for the state in the reports of the workers.
///
/// [`Statement::Sql`] takes exactly one of the statements below, with or without a `;` at its end.
/// The right column is the [`StatementResult`] variant of the reply.
///
/// ```text
/// CREATE WORKER 'worker-1:8080'                                                                CreatedWorker
///     SET ('worker-1:9090' AS DATA, 8 AS MAX_OPERATORS, 'worker-2:8080' AS DOWNSTREAM)
/// SHOW WORKERS WHERE HOST = 'worker-1:8080'                                                    Workers
/// SHOW VERSION WHERE HOST = 'worker-1:8080'                                                    WorkerVersions
/// DROP WORKER WHERE HOST = 'worker-1:8080'                                                     DroppedWorker
///
/// CREATE LOGICAL SOURCE demo(value UINT64)                                                     CreatedLogicalSource
/// SHOW LOGICAL SOURCES WHERE NAME = 'DEMO'                                                     LogicalSource
/// DROP LOGICAL SOURCE WHERE NAME = 'DEMO'                                                      DroppedLogicalSources
///
/// CREATE PHYSICAL SOURCE FOR demo TYPE File SET ('/data/input.csv' AS FILE_SOURCE.FILE_PATH,   CreatedPhysicalSource
///     'CSV' AS INPUT_FORMATTER."TYPE", 'worker-1:8080' AS "SOURCE"."HOST")
/// SHOW PHYSICAL SOURCES FOR demo WHERE ID = 1                                                  PhysicalSources
/// DROP PHYSICAL SOURCE WHERE ID = 1                                                            DroppedPhysicalSources
///
/// CREATE SINK result(value UINT64) TYPE File SET ('/data/output.csv' AS FILE_SINK.FILE_PATH,   CreatedSink
///     'CSV' AS OUTPUT_FORMATTER."TYPE", 'worker-1:8080' AS "SINK"."HOST")
/// SHOW SINKS WHERE NAME = 'RESULT'                                                             Sinks
/// DROP SINK WHERE NAME = 'RESULT'                                                              DroppedSinks
///
/// CREATE MODEL identity ('/models/identity.onnx') INPUT (f1 VARSIZED) OUTPUT (o1 VARSIZED)     CreatedMlModel
/// SHOW MODELS WHERE NAME = 'IDENTITY'                                                          MlModels
/// DROP MODEL WHERE NAME = 'IDENTITY'                                                           DroppedMlModels
///
/// SHOW INPUT FORMATTERS WHERE NAME = 'CSV'                                                     InputFormatters
///
/// SELECT value FROM demo INTO result                                                           CreatedQuery
/// CREATE QUERY doubled AS SELECT value * UINT64(2) AS value FROM demo INTO result              CreatedQuery
/// EXPLAIN SELECT value FROM demo INTO result                                                   ExplainedQuery
/// SHOW QUERIES WHERE ID = 1                                                                    Queries
/// STOP QUERY WHERE NAME = 'DOUBLED'                                                            StoppedQueries
/// DROP QUERY WHERE ID = 1                                                                      DroppedQueries
/// ```
///
/// Every `CREATE` accepts `IF NOT EXISTS` directly after the kind of entry, as in `CREATE SINK IF NOT EXISTS result ...`.
/// It then returns an existing entry and does not fail.
/// A filter compares one attribute with a constant.
/// The attribute is `HOST` for a worker, `ID` for a physical source, `ID` or `NAME` for a query, and `NAME` for every other entry.
/// The `WHERE` of a `SHOW` is optional.
/// `DROP` and `STOP` take a filter or `ALL`, and return the entries that matched, which can be none.
/// `DROP WORKER` always needs the filter.
/// The catalog stores an unquoted name in upper case, so `demo` is `DEMO` in a reply and in the filters above.
///
/// A `SELECT` without `CREATE QUERY` creates a query with a UUID as its name.
/// `STOP QUERY` keeps the query in the catalog, and `DROP QUERY` deletes it once it has terminated.
///
/// [`Statement::Watch`] and `ParsedStatement::WorkerStatus` have no SQL form.
/// `WorkerStatus` returns one worker with its query fragments.
/// [`Statement::Parsed`] takes the typed form of a statement and skips the SQL planner.
///
/// A failed call's error chain holds a [`CodedError`] if the failure has a code, such as `InvalidQuerySyntax` for SQL that does not parse.
/// A call fails with `coordinator shut down` when the coordinator no longer runs.
#[derive(Clone)]
pub struct Client(async_channel::Sender<Request>);

impl Client {
    pub const fn new(sender: async_channel::Sender<Request>) -> Self {
        Self(sender)
    }

    pub async fn send(&self, statement: Statement) -> Result<StatementResult> {
        let (reply, request) = Request::new(statement);
        let shut_down = || anyhow!("coordinator shut down");
        self.0.send(request).await.map_err(|_| shut_down())?;
        reply.await.map_err(|_| shut_down())?
    }

    /// Waits on the matches of `read` at the time of handling, so a query created later is not part of the wait.
    /// A passed timeout is not an error, and the reply has `expired` set.
    pub async fn watch(&self, read: GetQuery, wait: Wait) -> Result<Watched> {
        match self.send(Statement::Watch(read, wait)).await? {
            StatementResult::Watched(watched) => Ok(watched),
            other => bail!("a watch returned {other:?}"),
        }
    }

    /// Fails when the SQL does not create a query, and the coordinator still applies the statement.
    pub async fn create(&self, sql: String) -> Result<QueryWithFragments> {
        match self.send(Statement::Sql(sql)).await? {
            StatementResult::CreatedQuery(created) => Ok(created),
            other => bail!("the statement did not create a query: {other}"),
        }
    }

    pub async fn stop_queries(&self, stop: StopQuery) -> Result<Vec<QueryId>> {
        let stop = Statement::Parsed(ParsedStatement::StopQuery(stop));
        match self.send(stop).await? {
            StatementResult::StoppedQueries(stopped) => {
                Ok(stopped.into_iter().map(|query| query.id).collect())
            }
            other => bail!("a stop returned {other:?}"),
        }
    }

    /// Fails when a query does not exist, and otherwise with [`EarlyTermination`] or [`WaitTimeout`].
    pub async fn await_running(
        &self,
        ids: Vec<QueryId>,
        timeout: Option<Duration>,
    ) -> Result<Vec<QueryWithFragments>> {
        self.await_state(ids, Until::Running, timeout, Some(QueryState::Running))
            .await
    }

    /// Fails when a query does not exist, and otherwise with [`EarlyTermination`] or [`WaitTimeout`].
    pub async fn await_completed(
        &self,
        ids: Vec<QueryId>,
        timeout: Option<Duration>,
    ) -> Result<Vec<QueryWithFragments>> {
        self.await_state(ids, Until::Terminated, timeout, Some(QueryState::Completed))
            .await
    }

    /// A stopped or failed query counts as terminated, for a caller that has stopped or dropped the queries.
    /// A missing query, for example a dropped one, has no row and is not an error.
    /// Fails with [`WaitTimeout`] when the timeout passes.
    pub async fn await_terminated(
        &self,
        ids: Vec<QueryId>,
        timeout: Option<Duration>,
    ) -> Result<Vec<QueryWithFragments>> {
        self.await_state(ids, Until::Terminated, timeout, None)
            .await
    }

    /// Returns the rows of the last read when the timeout passes.
    pub async fn await_fresh(
        &self,
        read: GetQuery,
        timeout: Option<Duration>,
    ) -> Result<Vec<QueryWithFragments>> {
        let until = Until::Fresh;
        Ok(self.watch(read, Wait { until, timeout }).await?.rows)
    }

    async fn await_state(
        &self,
        ids: Vec<QueryId>,
        until: Until,
        timeout: Option<Duration>,
        expected: Option<QueryState>,
    ) -> Result<Vec<QueryWithFragments>> {
        let wait = Wait { until, timeout };
        let read = GetQuery::all().with_ids(ids.clone());
        resolve_wait(&ids, wait, expected, self.watch(read, wait).await?)
    }
}

fn resolve_wait(
    ids: &[QueryId],
    wait: Wait,
    expected: Option<QueryState>,
    Watched { rows, expired }: Watched,
) -> Result<Vec<QueryWithFragments>> {
    if let Some(expected) = expected {
        // A missing row does not show whether the query reached the expected state.
        if let Some(missing) = ids
            .iter()
            .find(|&&id| rows.iter().all(|row| row.query.id != id))
        {
            bail!("query {missing} does not exist or was dropped");
        }
        if let Some(row) = rows.iter().find(|row| row.query.state.ended_early()) {
            let row = row.clone();
            bail!(EarlyTermination { row, expected });
        }
    }
    WaitTimeout::check(wait, Watched { rows, expired })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Iterable;
    use test_strategy::proptest;

    const RUNNING: Wait = Wait {
        until: Until::Running,
        timeout: Some(Duration::from_secs(1)),
    };

    #[proptest]
    fn missing_row(id: QueryId) {
        let nothing = || Watched {
            rows: Vec::new(),
            expired: false,
        };
        let error = resolve_wait(&[id], RUNNING, Some(QueryState::Running), nothing()).unwrap_err();
        let message = format!("query {id} does not exist or was dropped");
        assert_eq!(error.to_string(), message);
        assert_eq!(resolve_wait(&[id], RUNNING, None, nothing()).unwrap(), []);
    }

    #[proptest]
    fn early_end(mut row: QueryWithFragments, expired: bool) {
        for state in QueryState::iter() {
            row.query.state = state;
            let ids = [row.query.id];
            let watched = Watched {
                rows: vec![row.clone()],
                expired,
            };
            let ended = resolve_wait(&ids, RUNNING, Some(QueryState::Running), watched)
                .is_err_and(|error| error.is::<EarlyTermination>());
            assert_eq!(ended, state.ended_early(), "{state}");
        }
    }

    #[proptest]
    fn expired_wait(row: QueryWithFragments) {
        let ids = [row.query.id];
        let watched = |expired| Watched {
            rows: vec![row.clone()],
            expired,
        };
        let error = resolve_wait(&ids, RUNNING, None, watched(true)).unwrap_err();
        let code = error.downcast_ref::<CodedError>().map(|coded| coded.code);
        assert_eq!(code, Some(ErrorCode::QueryWaitTimeout));
        assert!(error.is::<WaitTimeout>());
        let timeout = None;
        assert!(resolve_wait(&ids, Wait { timeout, ..RUNNING }, None, watched(true)).is_ok());
        let rows = resolve_wait(&ids, RUNNING, None, watched(false)).unwrap();
        assert_eq!(rows, [row]);
    }

    #[proptest]
    fn timeout_message(mut pending: QueryWithFragments, mut running: QueryWithFragments) {
        pending.query.state = QueryState::Pending;
        running.query.state = QueryState::Running;
        let (pending_id, running_id) = (pending.query.id, running.query.id);
        let one = WaitTimeout {
            rows: vec![pending, running],
            until: Until::Running,
            timeout: Duration::from_secs(15),
        };
        let expected =
            format!("query {pending_id} did not reach Running within 15s (state Pending)");
        assert_eq!(one.to_string(), expected);
        let several = WaitTimeout {
            timeout: Duration::from_millis(50),
            until: Until::Terminated,
            ..one
        };
        let expected = format!("queries {pending_id}, {running_id} did not terminate within 50ms");
        assert_eq!(several.to_string(), expected);
    }
}
