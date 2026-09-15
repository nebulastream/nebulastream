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

//! Coordinator startup and the blocking interface for C++ frontends.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use controller::worker_client::in_process::EmbeddedWorkerLauncher;
use model::database::{Database, StateBackend};
use model::error::{CodedError, ErrorCode};
use model::identifier::QueryId;
use model::query::query_state::QueryState;
use model::query::{GetQuery, Model as Query};
use model::request::{Statement, Until, Wait};
use model::statement::StatementResult;
use request_handler::{Client, EarlyTermination, WaitTimeout};
use tokio::runtime::{Handle, Runtime};
use tokio_util::sync::CancellationToken;

use crate::error::{FfiError, query_failure, query_failures};
use crate::planner::{FfiSqlPlanner, ffi::PlannerBridge};
use crate::worker::BridgeWorkerLauncher;
use ffi::WorkerMode;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    /// Shared structs, which are made available to both C++ and Rust.
    /// They may be shared by value across the FFI boundary.

    enum WorkerMode {
        Embedded,
        Remote,
    }

    struct ResolvedSourceConfig {
        source_config: String,
        parser_config: String,
    }

    enum CatalogBackend {
        /// In memory, implying the catalog is lost when the process exits.
        Memory,
        /// On disk, as single sqlite file.
        Sqlite,
    }

    /// Wait semantics applied to submitted statements.
    enum WaitMode {
        /// Replies as soon as the statement is applied to the catalog.
        None,
        /// For a statement that creates a query: when the query has completed or has terminated in another way.
        /// Any other statement returns as soon as it is applied.
        UntilCompleted,
    }

    enum QueryStatus {
        NoQuery,
        Incomplete,
        Completed,
    }

    /// The result of one submitted statement.
    struct StatementOutcome {
        /// Set when the statement failed: the submission or planning error, or the error of the first failed fragment.
        error: BridgeError,
        /// Every failure: one entry per failed fragment, or the one error above.
        errors: Vec<BridgeError>,
        /// Present when `query_status` is `Incomplete` or `Completed`.
        query_id: i64,
        query_status: QueryStatus,
        /// Elapsed execution time. Zero until both start and stop have been recorded.
        execution_ms: i64,
        /// The rendered result, as plain text or JSON.
        /// Empty when the statement failed.
        result: String,
    }

    // C++ functions called from the Rust side.
    unsafe extern "C++" {
        include!("BridgeConfig.hpp");
        include!("nes-coordinator-bridge/error.h");
        include!("nes-coordinator-bridge/planner.h");
        type BridgeError = crate::error::ffi::BridgeError;
        type PlannerBridge = crate::planner::ffi::PlannerBridge;

        fn make_planner_from_setup(
            setup_yaml: &str,
            mode: WorkerMode,
        ) -> Result<UniquePtr<PlannerBridge>>;

        fn resolve_setup_source(
            source_type: &str,
            host: &str,
            source_config: &str,
            parser_config: &str,
        ) -> Result<ResolvedSourceConfig>;
        fn resolve_setup_sink(
            sink_type: &str,
            host: &str,
            sink_config: &str,
            parser_config: &str,
        ) -> Result<String>;
    }

    impl Vec<BridgeError> {}

    // Rust functions called from a C++ frontend.
    extern "Rust" {
        /// A coordinator owned by a C++ frontend; dropping the box shuts it down.
        type Coordinator;

        fn start_coordinator(
            backend: CatalogBackend,
            mode: WorkerMode,
            planner: UniquePtr<PlannerBridge>,
        ) -> Result<Box<Coordinator>>;

        /// Runs one statement and returns when `wait` says.
        /// `timeout_ms` bounds the wait and fails it with `QueryWaitTimeout`. 0 means no timeout.
        /// A timeout does not stop the query. The outcome has its id.
        /// Does not throw. A failure is returned in the error field, so its code is kept.
        /// Safe to call from several threads at once.
        fn submit(
            &self,
            sql: &str,
            wait: WaitMode,
            timeout_ms: u64,
            as_json: bool,
        ) -> StatementOutcome;

        /// Releases current and subsequent calls that are waiting on the coordinator.
        fn cancel_waits(&self);

        /// Blocks until every query has terminated, or until the waits are cancelled.
        fn await_queries(&self);

        /// Blocks until every query is running or has ended, the timeout passes, or the waits are cancelled.
        /// A stopped, dropped or completed query satisfies the wait. A failed query reports its error.
        /// A timeout of 0 waits indefinitely.
        fn await_running(&self, query_ids: &[i64], timeout_ms: u64) -> BridgeError;
    }
}

/// Owns the runtime and request channel for a C++ frontend.
pub(crate) struct Coordinator {
    client: Client,
    runtime: Runtime,
    cancel_token: CancellationToken,
}

/// Opens the catalog and starts the coordinator with the C++ planner on the current Tokio runtime.
pub async fn start(
    state_backend: StateBackend,
    mode: WorkerMode,
    planner: cxx::UniquePtr<PlannerBridge>,
) -> Result<Client> {
    const REQUEST_QUEUE_CAPACITY: usize = 1024;

    tracing::info!("starting");
    ensure!(!planner.is_null(), "coordinator needs a SQL planner");
    let launcher: Option<Arc<dyn EmbeddedWorkerLauncher>> = match mode {
        WorkerMode::Embedded => Some(Arc::new(BridgeWorkerLauncher)),
        _ => None,
    };
    let db = Database::open(state_backend).await?;
    let planner = Arc::new(FfiSqlPlanner {
        rt_handle: Handle::current(),
        bridge: planner,
    });
    let (sender, receiver) = async_channel::bounded(REQUEST_QUEUE_CAPACITY);
    tokio::spawn(coordinator::run(db, Some(planner), launcher, receiver));
    Ok(Client::new(sender))
}

pub(crate) fn start_coordinator(
    backend: ffi::CatalogBackend,
    mode: WorkerMode,
    planner: cxx::UniquePtr<PlannerBridge>,
) -> Result<Box<Coordinator>, FfiError> {
    let state_backend = match backend {
        ffi::CatalogBackend::Sqlite => StateBackend::Sqlite,
        _ => StateBackend::Memory,
    };
    let runtime = Runtime::new().context("failed to create coordinator runtime")?;
    let client = runtime.block_on(start(state_backend, mode, planner))?;
    Ok(Box::new(Coordinator {
        client,
        runtime,
        cancel_token: CancellationToken::new(),
    }))
}

impl Coordinator {
    fn cancel_waits(&self) {
        self.cancel_token.cancel();
    }

    /// Cancellation releases the caller. The coordinator may still apply a submitted request.
    fn wait<T>(&self, request: impl Future<Output = Result<T>>) -> Result<T> {
        self.runtime
            .block_on(self.cancel_token.run_until_cancelled(request))
            .unwrap_or_else(|| {
                Err(CodedError::new(
                    ErrorCode::QueryWaitCancelled,
                    "the wait was cancelled before the statement returned",
                )
                .into())
            })
    }

    fn await_queries(&self) {
        let wait = Wait {
            until: Until::Terminated,
            timeout: None,
        };
        let _ = self.wait(self.client.watch(GetQuery::all(), wait));
    }

    fn await_running(&self, query_ids: &[i64], timeout_ms: u64) -> ffi::BridgeError {
        let ids = query_ids.iter().copied().map(QueryId::from).collect();
        let wait = Wait {
            until: Until::Running,
            timeout: (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms)),
        };
        self.wait(async {
            let watched = self
                .client
                .watch(GetQuery::all().with_ids(ids), wait)
                .await?;
            if let Some(failed) = watched
                .rows
                .iter()
                .find(|row| row.query.state == QueryState::Failed)
            {
                return Ok(query_failure(&failed.query));
            }
            WaitTimeout::check(wait, watched)?;
            Ok(ffi::BridgeError::default())
        })
        .unwrap_or_else(|error| (&error).into())
    }

    fn submit(
        &self,
        sql: &str,
        wait: ffi::WaitMode,
        timeout_ms: u64,
        as_json: bool,
    ) -> ffi::StatementOutcome {
        let result = self.wait(async {
            let result = self.client.send(Statement::Sql(sql.to_owned())).await?;
            match (wait, result) {
                (ffi::WaitMode::UntilCompleted, StatementResult::CreatedQuery(created)) => {
                    let timeout = (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms));
                    let rows = self
                        .client
                        .await_completed(vec![created.query.id], timeout)
                        .await?;
                    let completed = rows
                        .into_iter()
                        .next()
                        .context("query completion returned no row")?;
                    Ok(StatementResult::CreatedQuery(completed))
                }
                (_, result) => Ok(result),
            }
        });
        result
            .and_then(|result| {
                let rendered = if as_json {
                    serde_json::to_string_pretty(&result)?
                } else {
                    result.to_string()
                };
                let query = match &result {
                    StatementResult::CreatedQuery(created) => Some(&created.query),
                    _ => None,
                };
                Ok(ffi::StatementOutcome::new(
                    query,
                    rendered,
                    ffi::BridgeError::default(),
                    Vec::new(),
                ))
            })
            .unwrap_or_else(|error| ffi::StatementOutcome::failed(&error))
    }
}

impl ffi::StatementOutcome {
    fn new(
        query: Option<&Query>,
        result: String,
        error: ffi::BridgeError,
        errors: Vec<ffi::BridgeError>,
    ) -> Self {
        let (query_id, query_status, execution_ms) =
            query.map_or((0, ffi::QueryStatus::NoQuery, 0), |query| {
                let status = if query.state == QueryState::Completed {
                    ffi::QueryStatus::Completed
                } else {
                    ffi::QueryStatus::Incomplete
                };
                let elapsed = query
                    .start_timestamp
                    .zip(query.stop_timestamp)
                    .map_or(0, |(start, stop)| {
                        (stop.timestamp_millis() - start.timestamp_millis()).max(0)
                    });
                (*query.id, status, elapsed)
            });
        Self {
            error,
            errors,
            query_id,
            query_status,
            execution_ms,
            result,
        }
    }

    fn failed(error: &anyhow::Error) -> Self {
        let (query, error) =
            if let Some(termination @ EarlyTermination { row, .. }) = error.downcast_ref() {
                if row.query.state != QueryState::Stopped {
                    return Self::new(
                        Some(&row.query),
                        String::new(),
                        query_failure(&row.query),
                        query_failures(row),
                    );
                }
                // A stopped query has no failure recorded, so it ends the wait as cancelled.
                let cancelled = CodedError::new(ErrorCode::QueryWaitCancelled, termination);
                (Some(&row.query), ffi::BridgeError::from(&cancelled))
            } else {
                // Keep the timed-out query's id so the caller can stop it.
                let query = error
                    .downcast_ref::<WaitTimeout>()
                    .and_then(|timeout| timeout.rows.first())
                    .map(|row| &row.query);
                (query, ffi::BridgeError::from(error))
            };
        let primary = ffi::BridgeError {
            code: error.code,
            msg: error.msg.clone(),
        };
        Self::new(query, String::new(), primary, vec![error])
    }
}
