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
use model::format::ResultTable;
use model::identifier::QueryId;
use model::query::query_state::QueryState;
use model::query::{GetQuery, Model as Query};
use model::statement::{ParsedStatement, Statement, StatementResult, Until, Wait};
use model::worker::CreateWorker;
use request_handler::{Client, EarlyTermination, WaitTimeout};
use tokio::runtime::{Handle, Runtime};
use tokio_util::sync::CancellationToken;

use crate::error::{query_failure, query_failures};
use crate::planner::{FfiSqlPlanner, ffi::PlannerBridge};
use crate::worker::BridgeWorkerLauncher;
use ffi::WorkerMode;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    // Shared structs, which are made available to both C++ and Rust.
    // They may be shared by value across the FFI boundary.

    /// Where the workers of the coordinator run.
    enum WorkerMode {
        /// In the process of the coordinator, which starts one for each worker of the catalog.
        Embedded,
        /// In separate processes, and the coordinator reaches them over gRPC.
        Remote,
    }

    struct ResolvedSourceConfig {
        source_config: String,
        parser_config: String,
    }

    struct SplitOptions {
        optimizer: String,
        worker: String,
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

    /// How the coordinator renders the result of each statement.
    /// It is unrelated to the output formatter of a sink.
    enum OutputFormat {
        Text,
        Json,
    }

    /// Whether the outcome of a statement has a query, and whether that query completed.
    enum QueryStatus {
        /// The statement created no query, or the call failed without a query to report.
        NoQuery,
        /// The query is in any state other than completed, which includes a failed and a stopped query.
        Incomplete,
        Completed,
    }

    /// A failure from the Rust side for a C++ frontend, or none.
    /// cxx shared structs cannot hold an `Option`, so a zero code means that nothing failed.
    /// The default value is that absence.
    #[derive(Default)]
    struct BridgeError {
        code: u16,
        msg: String,
    }

    /// The result of one submitted statement.
    struct StatementOutcome {
        /// Empty when the statement succeeded.
        /// A query that failed during the wait has one entry per failed fragment, and at least one.
        /// Every other failure has one entry.
        errors: Vec<BridgeError>,
        /// 0 when `query_status` is `NoQuery`.
        query_id: i64,
        query_status: QueryStatus,
        /// The time between the start and the stop of the query.
        /// Zero while the query has no start or no stop timestamp.
        execution_ms: i64,
        /// The rendered result, as plain text or JSON.
        /// Empty when the statement failed.
        result: String,
    }

    // C++ functions called from the Rust side.
    unsafe extern "C++" {
        include!("BridgeConfig.hpp");
        // Required for the `Result` functions below, although nothing refers to it: see the comment in the header.
        include!("BridgeError.hpp");
        include!("nes-coordinator-bridge/planner.h");
        type PlannerBridge = crate::planner::ffi::PlannerBridge;

        fn make_planner(options_json: &str, mode: WorkerMode) -> Result<UniquePtr<PlannerBridge>>;

        fn split_options(arguments: &Vec<String>) -> Result<SplitOptions>;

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

    // Rust functions called from a C++ frontend.
    extern "Rust" {
        /// The coordinator of a C++ frontend.
        /// Dropping the box shuts it down.
        type Coordinator;

        /// Throws `rust::Error` when the coordinator cannot start.
        /// The error has a message and no error code.
        fn start_coordinator(
            backend: CatalogBackend,
            mode: WorkerMode,
            planner: UniquePtr<PlannerBridge>,
            format: OutputFormat,
        ) -> Result<Box<Coordinator>>;

        /// The host address of the embedded worker, which is also the planner's default host in embedded mode.
        fn embedded_worker_host() -> String;

        /// Runs one statement and returns according to `wait`.
        /// `timeout_ms` bounds the wait and fails it with `QueryWaitTimeout`.
        /// 0 means no timeout.
        /// A timeout does not stop the query.
        /// The outcome has its id.
        /// Does not throw.
        /// The outcome lists every failure in `errors`, so each failure keeps its code.
        /// Safe to call from several threads concurrently.
        fn submit(&self, sql: &str, wait: WaitMode, timeout_ms: u64) -> StatementOutcome;

        /// Releases current and subsequent calls that are waiting on the coordinator.
        fn cancel_waits(&self);

        /// Blocks until every query has terminated, or until the waits are cancelled.
        fn await_queries(&self);

        /// Blocks until every query of `query_ids` is running or has ended, the timeout passes, or a caller cancels the waits.
        /// A stopped, dropped or completed query satisfies the wait.
        /// A failed query, a timeout and a cancellation each return an error.
        /// A timeout of 0 waits indefinitely.
        fn await_running(&self, query_ids: &[i64], timeout_ms: u64) -> BridgeError;
    }
}

pub(crate) struct Coordinator {
    client: Client,
    runtime: Runtime,
    cancel_token: CancellationToken,
    format: ffi::OutputFormat,
}

/// Opens the catalog and starts the coordinator with the C++ planner on the current Tokio runtime.
/// The coordinator runs until the caller has dropped every clone of the returned client.
pub async fn start(
    backend: ffi::CatalogBackend,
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
    let state_backend = match backend {
        ffi::CatalogBackend::Sqlite => StateBackend::Sqlite,
        _ => StateBackend::Memory,
    };
    let db = Database::open(state_backend).await?;
    let planner = Arc::new(FfiSqlPlanner {
        rt_handle: Handle::current(),
        bridge: planner,
    });
    let (sender, receiver) = async_channel::bounded(REQUEST_QUEUE_CAPACITY);
    tokio::spawn(request_handler::run(db, Some(planner), launcher, receiver));
    Ok(Client::new(sender))
}

const EMBEDDED_WORKER_HOST: &str = "localhost:8080";
const EMBEDDED_WORKER_DATA: &str = "localhost:9090";

pub(crate) fn embedded_worker_host() -> String {
    EMBEDDED_WORKER_HOST.to_owned()
}

/// Registers the worker of this process at the planner's default host, so the planner places a source or sink without a host on it.
/// Nothing listens on either address.
/// A persistent catalog keeps the worker of an earlier session, and `config` then has no effect.
pub async fn register_embedded_worker(client: &Client, config: serde_json::Value) -> Result<()> {
    let worker = CreateWorker {
        host_addr: EMBEDDED_WORKER_HOST.parse().map_err(anyhow::Error::msg)?,
        data_addr: EMBEDDED_WORKER_DATA.parse().map_err(anyhow::Error::msg)?,
        max_operators: None,
        peers: Vec::new(),
        config,
        if_not_exists: true,
    };
    client
        .send(Statement::Parsed(ParsedStatement::CreateWorker(worker)))
        .await?;
    Ok(())
}

pub(crate) fn start_coordinator(
    backend: ffi::CatalogBackend,
    mode: ffi::WorkerMode,
    planner: cxx::UniquePtr<PlannerBridge>,
    format: ffi::OutputFormat,
) -> Result<Box<Coordinator>, String> {
    let runtime = Runtime::new()
        .context("failed to create coordinator runtime")
        .map_err(|error| format!("{error:#}"))?;
    let client = runtime
        .block_on(start(backend, mode, planner))
        .map_err(|error| format!("{error:#}"))?;
    Ok(Box::new(Coordinator {
        client,
        runtime,
        cancel_token: CancellationToken::new(),
        format,
    }))
}

impl Coordinator {
    fn cancel_waits(&self) {
        self.cancel_token.cancel();
    }

    /// Cancellation releases the caller.
    /// The coordinator may still apply a submitted request.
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

    fn submit(&self, sql: &str, wait: ffi::WaitMode, timeout_ms: u64) -> ffi::StatementOutcome {
        self.wait(async {
            let result = self.client.send(Statement::Sql(sql.to_owned())).await?;
            match (wait, result) {
                (ffi::WaitMode::UntilCompleted, StatementResult::CreatedQuery(created)) => {
                    let timeout = (timeout_ms > 0).then(|| Duration::from_millis(timeout_ms));
                    let completed = self
                        .client
                        .await_completed(vec![created.query.id], timeout)
                        .await?
                        .into_iter()
                        .next()
                        .context("query completion returned no row")?;
                    Ok(StatementResult::CreatedQuery(completed))
                }
                (_, result) => Ok(result),
            }
        })
        .and_then(|result| {
            let rendered = match self.format {
                ffi::OutputFormat::Json => {
                    serde_json::to_string_pretty(&ResultTable::from(&result))?
                }
                _ => result.to_string(),
            };
            let query = match &result {
                StatementResult::CreatedQuery(created) => Some(&created.query),
                _ => None,
            };
            Ok(ffi::StatementOutcome::new(query, rendered, Vec::new()))
        })
        .unwrap_or_else(|error| ffi::StatementOutcome::failed(&error))
    }
}

impl ffi::StatementOutcome {
    fn new(query: Option<&Query>, result: String, errors: Vec<ffi::BridgeError>) -> Self {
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
                    return Self::new(Some(&row.query), String::new(), query_failures(row));
                }
                // A stopped query has no failure recorded, so it ends the wait as cancelled.
                let cancelled = ffi::BridgeError {
                    code: ErrorCode::QueryWaitCancelled as u16,
                    msg: termination.to_string(),
                };
                (Some(&row.query), cancelled)
            } else {
                // Keep the timed-out query's id so the caller can stop it.
                let query = error
                    .downcast_ref::<WaitTimeout>()
                    .and_then(|timeout| timeout.rows.first())
                    .map(|row| &row.query);
                (query, ffi::BridgeError::from(error))
            };
        Self::new(query, String::new(), vec![error])
    }
}
