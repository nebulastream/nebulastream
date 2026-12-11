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
mod start;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand, ValueEnum};
use coordinator_bridge::{CatalogBackend, WorkerMode, coded};
use futures::future::join_all;
use model::identifier::{QueryFragmentId, QueryId};
use model::query::{GetQuery, QueryWithFragments, StopQuery};
use model::statement::{ParsedStatement, Statement, StatementResult};
use model::worker::GetWorker;
use model::worker::endpoint::NetworkAddr;
use request_handler::Client;
use std::collections::HashMap;
use std::time::Duration;
use tokio::runtime::Runtime;
use tracing::error;

unsafe extern "C" {
    fn nebucli_enable_debug_logging();
}

/// Bounds the wait for a query to run after `start`, and for a query to terminate after `stop` without `--wait`.
pub(crate) const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Parser)]
#[command(name = "nebucli")]
struct Cli {
    /// Enable debug logging
    #[arg(short = 'd', long)]
    debug: bool,

    /// Run queries on an in-process embedded worker instead of deploying to remote workers
    #[arg(long)]
    embedded: bool,

    /// Path to setup file, or '-' for stdin
    #[arg(short = 's', long = "setup")]
    setup: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Submit queries from setup file or CLI args
    Start {
        /// Block until all queries reach the Completed state, not only Running
        #[arg(long = "until-completed")]
        until_completed: bool,
        #[arg(trailing_var_arg = true)]
        queries: Vec<String>,
    },
    /// Stop running queries by ID
    Stop {
        #[arg(required = true)]
        query_ids: Vec<i64>,
        /// Wait up to N seconds, instead of the default timeout, for the queries to reach a terminal state
        #[arg(long, short)]
        wait: Option<u64>,
    },
    /// Show the given queries, or all queries, with their fragments and the state of each fragment's worker
    Status {
        /// Wait up to N seconds for a status of every fragment that is newer than this request
        #[arg(long, short)]
        wait: Option<u64>,
        query_ids: Vec<i64>,
    },
    /// Turn tracing of the given running queries on or off; turning a query on also turns recording of the event trace on on its
    /// workers. Without queries, turn recording on or off on all workers. Needs workers built with NES_EVENT_TRACE_BACKENDS.
    Trace {
        state: TraceState,
        query_ids: Vec<i64>,
    },
    /// Print query plans without executing
    Dump {
        #[arg(trailing_var_arg = true)]
        queries: Vec<String>,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum TraceState {
    On,
    Off,
}

pub fn run() -> anyhow::Result<()> {
    let result = run_inner();
    if let Err(e) = &result {
        error!("{e:#}");
    }
    result
}

fn run_inner() -> anyhow::Result<()> {
    let cli = Cli::parse();

    if cli.debug {
        // SAFETY: the C++ entry point sets up the logger before it calls into Rust, and the function takes no arguments.
        unsafe { nebucli_enable_debug_logging() };
    }

    let mode = if cli.embedded {
        WorkerMode::Embedded
    } else {
        WorkerMode::Remote
    };
    let (setup, planner) = match cli.command {
        Command::Start { .. } | Command::Dump { .. } => {
            let setup = start::load_setup_file(cli.setup.as_deref())?;
            let options = start::flatten_cfg(&setup.optimizer, "optimizer")
                .context("optimizer configuration")?;
            (
                Some(setup),
                coordinator_bridge::make_planner(&options.to_string(), mode).map_err(coded)?,
            )
        }
        Command::Trace { .. } if cli.embedded => {
            bail!("trace needs remote workers, because embedded workers stop with this process")
        }
        // `stop`, `status` and `trace` plan no SQL, but the coordinator does not start without a planner, so they get a default one.
        _ => (
            None,
            coordinator_bridge::make_planner("{}", mode).map_err(coded)?,
        ),
    };
    let runtime = Runtime::new().context("failed to create coordinator runtime")?;
    runtime.block_on(async {
        // Every invocation is a new process, so the catalog is on disk, where `stop` and `status` find the queries of an earlier `start`.
        let client = coordinator_bridge::start(CatalogBackend::Sqlite, mode, planner).await?;
        run_command(&client, cli.command, setup, cli.embedded).await
    })
}

async fn run_command(
    client: &Client,
    command: Command,
    setup: Option<start::Setup>,
    embedded: bool,
) -> anyhow::Result<()> {
    match command {
        Command::Start {
            until_completed,
            queries,
        } => {
            start::run(client, setup.unwrap(), embedded, &queries, until_completed).await?;
        }
        Command::Stop { query_ids, wait } => {
            let timeout = wait
                .map(Duration::from_secs)
                .unwrap_or(DEFAULT_REQUEST_TIMEOUT);
            let errors: Vec<_> = join_all(query_ids.into_iter().map(|id| async move {
                let stmt = StopQuery::all().with_filters(GetQuery::all().with_id(QueryId::new(id)));
                let stopped = client.stop_queries(stmt).await?;
                if stopped.is_empty() {
                    bail!("no query with id {id}");
                }
                client.await_terminated(stopped, Some(timeout)).await
            }))
            .await
            .into_iter()
            .filter_map(Result::err)
            .collect();
            if !errors.is_empty() {
                let reasons: Vec<_> = errors.iter().map(|err| format!("{err:#}")).collect();
                bail!(
                    "{} stop request(s) failed: {}",
                    errors.len(),
                    reasons.join("; ")
                );
            }
        }
        Command::Status { wait, query_ids } => {
            let req = if query_ids.is_empty() {
                GetQuery::all().with_fragments()
            } else {
                GetQuery::all()
                    .with_ids(query_ids.into_iter().map(QueryId::new).collect())
                    .with_fragments()
            };
            let queries = match wait {
                Some(secs) => {
                    let timeout = Some(Duration::from_secs(secs));
                    client.await_fresh(req, timeout).await?
                }
                None => match client
                    .send(Statement::Parsed(ParsedStatement::GetQuery(req)))
                    .await?
                {
                    StatementResult::Queries(queries) => queries,
                    _ => return Ok(()),
                },
            };

            let workers_resp = client
                .send(Statement::Parsed(ParsedStatement::GetWorker(
                    GetWorker::all(),
                )))
                .await?;
            let worker_states: HashMap<NetworkAddr, _> = match workers_resp {
                StatementResult::Workers(workers) => workers
                    .into_iter()
                    .map(|w| (w.host_addr, w.current_state))
                    .collect(),
                _ => HashMap::new(),
            };

            let output: Vec<_> = queries
                .into_iter()
                .map(
                    |QueryWithFragments {
                         query: q,
                         fragments,
                     }| {
                        let mut val = serde_json::to_value(&q).unwrap();
                        let augmented: Vec<_> = fragments
                            .into_iter()
                            .map(|f| {
                                let host = f.host_addr.clone();
                                let mut f_val = serde_json::to_value(&f).unwrap();
                                f_val.as_object_mut().unwrap().insert(
                                    "worker_state".to_string(),
                                    serde_json::to_value(worker_states.get(&host)).unwrap(),
                                );
                                f_val
                            })
                            .collect();
                        val.as_object_mut().unwrap().insert(
                            "fragments".to_string(),
                            serde_json::to_value(&augmented).unwrap(),
                        );
                        val
                    },
                )
                .collect();
            println!("{}", serde_json::to_string_pretty(&output)?);
        }
        Command::Trace { state, query_ids } => {
            trace(client, matches!(state, TraceState::On), query_ids).await?;
        }
        Command::Dump { queries } => {
            // EXPLAIN plans a query against the catalog, so the catalog needs the sources and sinks of the setup file.
            let file_queries = start::send_setup(client, setup.unwrap(), embedded).await?;
            let queries = if queries.is_empty() {
                file_queries
            } else {
                queries
            };
            for query in &queries {
                let result = client
                    .send(Statement::Sql(format!("EXPLAIN {query}")))
                    .await?;
                println!("{result}");
            }
        }
    }

    Ok(())
}

async fn trace(client: &Client, enabled: bool, query_ids: Vec<i64>) -> anyhow::Result<()> {
    let state = if enabled { "on" } else { "off" };
    let targets: Vec<(NetworkAddr, Option<QueryFragmentId>)> = if query_ids.is_empty() {
        match client
            .send(Statement::Parsed(ParsedStatement::GetWorker(
                GetWorker::all(),
            )))
            .await?
        {
            StatementResult::Workers(workers) => workers
                .into_iter()
                .map(|worker| (worker.host_addr, None))
                .collect(),
            _ => Vec::new(),
        }
    } else {
        let req = GetQuery::all()
            .with_ids(query_ids.iter().copied().map(QueryId::new).collect())
            .with_fragments();
        let StatementResult::Queries(queries) = client
            .send(Statement::Parsed(ParsedStatement::GetQuery(req)))
            .await?
        else {
            bail!("no queries with ids {query_ids:?}");
        };
        for id in &query_ids {
            if !queries.iter().any(|q| *q.query.id == *id) {
                bail!("no query with id {id}");
            }
        }
        queries
            .into_iter()
            .flat_map(|q| q.fragments)
            .map(|fragment| (fragment.host_addr, Some(fragment.id)))
            .collect()
    };

    let errors: Vec<_> = join_all(
        targets
            .into_iter()
            .map(|(addr, fragment)| controller::set_event_tracing(addr, fragment, enabled)),
    )
    .await
    .into_iter()
    .filter_map(Result::err)
    .collect();
    if !errors.is_empty() {
        let reasons: Vec<_> = errors.iter().map(|err| format!("{err:#}")).collect();
        bail!(
            "{} trace request(s) failed: {}",
            errors.len(),
            reasons.join("; ")
        );
    }
    if query_ids.is_empty() {
        println!("all workers: event trace recording {state}");
    } else {
        for id in query_ids {
            println!("{id}: tracing {state}");
        }
    }
    Ok(())
}

#[unsafe(no_mangle)]
pub extern "C" fn nebucli_main() -> i32 {
    match run() {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("Error: {e:#}");
            1
        }
    }
}
