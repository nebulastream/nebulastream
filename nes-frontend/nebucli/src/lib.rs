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
use clap::{Parser, Subcommand};
use coordinator_bridge::{CatalogBackend, WorkerMode, coded};
use futures::future::join_all;
use model::identifier::QueryId;
use model::name::Identifier;
use model::query::{GetQuery, QueryWithFragments, StopQuery};
use model::statement::{ParsedStatement, Statement, StatementResult};
use model::worker::GetWorker;
use model::worker::endpoint::NetworkAddr;
use request_handler::Client;
use std::collections::HashMap;
use std::str::FromStr;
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
    /// Stop running queries by ID or name, or the named queries of the setup file when none is given
    Stop {
        query_ids: Vec<QueryRef>,
        /// Wait up to N seconds, instead of the default timeout, for the queries to reach a terminal state
        #[arg(long, short)]
        wait: Option<u64>,
    },
    /// Show the given queries with their fragments and the state of each fragment's worker.
    /// Without arguments, show the named queries of the setup file, or all queries when there is no setup file or no named query.
    Status {
        /// Wait up to N seconds for a status of every fragment that is newer than this request
        #[arg(long, short)]
        wait: Option<u64>,
        query_ids: Vec<QueryRef>,
    },
    /// Print query plans without executing
    Dump {
        #[arg(trailing_var_arg = true)]
        queries: Vec<String>,
    },
}

/// A query on the command line: a number is a query id, any other text is a query name.
#[derive(Clone)]
enum QueryRef {
    Id(QueryId),
    Name(Identifier),
}

impl FromStr for QueryRef {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> anyhow::Result<Self> {
        if let Ok(id) = s.parse::<i64>() {
            return Ok(Self::Id(QueryId::new(id)));
        }
        Ok(Self::Name(Identifier::parse(s)?))
    }
}

impl std::fmt::Display for QueryRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Id(id) => write!(f, "id {}", **id),
            Self::Name(name) => write!(f, "name {name}"),
        }
    }
}

impl QueryRef {
    fn filter(&self) -> GetQuery {
        match self {
            Self::Id(id) => GetQuery::all().with_id(*id),
            Self::Name(name) => GetQuery {
                name: Some(name.clone()),
                ..GetQuery::all()
            },
        }
    }
}

/// Without query arguments, `stop` and `status` select the named queries of the setup file.
/// Returns `None` when there is no setup file.
fn queries_or_setup_names(
    queries: Vec<QueryRef>,
    setup_path: Option<&str>,
) -> anyhow::Result<Option<Vec<QueryRef>>> {
    if !queries.is_empty() {
        return Ok(Some(queries));
    }
    Ok(start::setup_query_names(setup_path)?
        .map(|names| names.into_iter().map(QueryRef::Name).collect()))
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
    // `stop` and `status` without query arguments read the query names from the setup file.
    let command = match cli.command {
        Command::Stop { query_ids, wait } => {
            let Some(query_ids) = queries_or_setup_names(query_ids, cli.setup.as_deref())?
                .filter(|queries| !queries.is_empty())
            else {
                bail!(
                    "no queries to stop (pass query ids or names, or name the queries in the setup file)"
                );
            };
            Command::Stop { query_ids, wait }
        }
        Command::Status { wait, query_ids } => Command::Status {
            wait,
            query_ids: queries_or_setup_names(query_ids, cli.setup.as_deref())?.unwrap_or_default(),
        },
        command => command,
    };

    let (setup, planner) = match command {
        Command::Start { .. } | Command::Dump { .. } => {
            let setup = start::load_setup_file(cli.setup.as_deref())?;
            let options = start::flatten_cfg(&setup.optimizer, "optimizer")
                .context("optimizer configuration")?;
            (
                Some(setup),
                coordinator_bridge::make_planner(&options.to_string(), mode).map_err(coded)?,
            )
        }
        // `stop` and `status` plan no SQL, but the coordinator does not start without a planner, so they get a default one.
        _ => (
            None,
            coordinator_bridge::make_planner("{}", mode).map_err(coded)?,
        ),
    };
    let runtime = Runtime::new().context("failed to create coordinator runtime")?;
    runtime.block_on(async {
        // Every invocation is a new process, so the catalog is on disk, where `stop` and `status` find the queries of an earlier `start`.
        let client = coordinator_bridge::start(CatalogBackend::Sqlite, mode, planner).await?;
        run_command(&client, command, setup, cli.embedded).await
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
            let errors: Vec<_> = join_all(query_ids.into_iter().map(|query| async move {
                let stmt = StopQuery::all().with_filters(query.filter());
                let stopped = client.stop_queries(stmt).await?;
                if stopped.is_empty() {
                    bail!("no query with {query}");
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
            // GetQuery matches one name at a time, so every name gets a read of its own, and all ids share one read.
            let mut ids = Vec::new();
            let mut reads = Vec::new();
            for query in &query_ids {
                match query {
                    QueryRef::Id(id) => ids.push(*id),
                    QueryRef::Name(_) => reads.push(query.filter()),
                }
            }
            if !ids.is_empty() {
                reads.push(GetQuery::all().with_ids(ids));
            }
            if reads.is_empty() {
                reads.push(GetQuery::all());
            }
            let timeout = wait.map(Duration::from_secs);
            let mut queries = Vec::new();
            for read in reads {
                let req = read.with_fragments();
                let rows = match timeout {
                    Some(timeout) => client.await_fresh(req, Some(timeout)).await?,
                    None => match client
                        .send(Statement::Parsed(ParsedStatement::GetQuery(req)))
                        .await?
                    {
                        StatementResult::Queries(queries) => queries,
                        _ => vec![],
                    },
                };
                queries.extend(rows);
            }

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
        Command::Dump { queries } => {
            // EXPLAIN plans a query against the catalog, so the catalog needs the sources and sinks of the setup file.
            let file_queries = start::send_setup(client, setup.unwrap(), embedded).await?;
            let queries = if queries.is_empty() {
                file_queries
            } else {
                queries
                    .into_iter()
                    .map(start::SetupQuery::unnamed)
                    .collect()
            };
            for query in &queries {
                let result = client
                    .send(Statement::Sql(format!("EXPLAIN {}", query.sql)))
                    .await?;
                match &query.name {
                    Some(name) => println!("{name}: {result}"),
                    None => println!("{result}"),
                }
            }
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
