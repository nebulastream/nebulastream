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
mod invocation;
mod sql_args;
mod sql_execution;
mod sql_input;
mod sql_output;
mod start;
mod statement_splitter;

use anyhow::{Context, bail};
use clap::{Parser, Subcommand};
use coordinator_bridge::{CatalogBackend, WorkerMode, coded};
use futures::future::join_all;
use invocation::Invocation;
use model::database::Database;
use model::identifier::QueryId;
use model::query::{GetQuery, QueryWithFragments, StopQuery};
use model::statement::{ParsedStatement, Statement, StatementResult};
use model::worker::GetWorker;
use request_handler::Client;
use std::collections::HashMap;
use std::io::{self, IsTerminal, Write};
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

    /// Path to setup file, or '-' for stdin
    #[arg(short = 's', long = "setup")]
    setup: Option<String>,

    #[command(subcommand)]
    command: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Clear the shared catalog if all query fragments have finished
    Reset,
    #[command(flatten)]
    Query(Command),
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
    /// Print query plans without executing
    Dump {
        #[arg(trailing_var_arg = true)]
        queries: Vec<String>,
    },
}

/// `Ok(1)` means the CLI already reported a statement error and finished the script.
/// The caller prints a diagnostic only for `Err`.
pub fn run() -> anyhow::Result<i32> {
    run_inner().inspect_err(|e| error!("{e:#}"))
}

fn run_inner() -> anyhow::Result<i32> {
    let matches = Invocation::command().get_matches();
    let invocation = Invocation::from_matches(&matches, io::stdin().is_terminal())
        .unwrap_or_else(|error| error.exit());

    if matches.get_flag("debug") {
        // SAFETY: the C++ entry point sets up the logger before it calls into Rust, and the function takes no arguments.
        unsafe { nebucli_enable_debug_logging() };
    }

    match invocation {
        Invocation::Legacy(cli) => run_legacy(cli).map(|()| 0),
        Invocation::Sql(command) => sql_execution::run(command),
    }
}

fn run_legacy(cli: Cli) -> anyhow::Result<()> {
    let runtime = Runtime::new().context("failed to create coordinator runtime")?;
    let command = match cli.command {
        Action::Reset => return runtime.block_on(Database::reset()),
        Action::Query(command) => command,
    };
    let setup = match command {
        Command::Start { .. } | Command::Dump { .. } => {
            start::load_setup_file(cli.setup.as_deref())?
        }
        _ => start::Setup::default(),
    };
    let options =
        start::flatten_cfg(&setup.optimizer, "optimizer").context("optimizer configuration")?;
    let planner = coordinator_bridge::make_planner(&options.to_string()).map_err(coded)?;
    let (statements, queries) = setup.into_statements()?;
    runtime.block_on(async {
        let client =
            coordinator_bridge::start(CatalogBackend::Sqlite, WorkerMode::Remote, planner).await?;
        start::send_setup(&client, statements).await?;
        run_command(&client, command, queries).await
    })
}

async fn run_command(
    client: &Client,
    mut command: Command,
    file_queries: Vec<String>,
) -> anyhow::Result<()> {
    if let Command::Start { queries, .. } | Command::Dump { queries } = &mut command
        && queries.is_empty()
    {
        *queries = file_queries;
    }
    match command {
        Command::Start {
            until_completed,
            queries,
        } => {
            start::run(client, queries, until_completed).await?;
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
            let worker_states: HashMap<_, _> = match workers_resp {
                StatementResult::Workers(workers) => workers
                    .into_iter()
                    .map(|w| (w.name, w.current_state))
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
                                let mut f_val = serde_json::to_value(&f).unwrap();
                                f_val.as_object_mut().unwrap().insert(
                                    "worker_state".to_string(),
                                    serde_json::to_value(worker_states.get(&f.worker)).unwrap(),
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
        Command::Dump { queries } => {
            for query in queries {
                let result = client
                    .send(Statement::Sql(format!("EXPLAIN {query}")))
                    .await?;
                println!("{result}");
            }
        }
    }

    Ok(())
}

#[unsafe(no_mangle)]
pub extern "C" fn nebucli_main() -> i32 {
    run().unwrap_or_else(|e| {
        // A failed write to stderr must not panic across the C boundary.
        let _ = writeln!(io::stderr().lock(), "Error: {e:#}");
        1
    })
}
