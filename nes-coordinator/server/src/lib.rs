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

use anyhow::Context;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::post;
use axum::{Json, Router};
use clap::Parser;
use coordinator_bridge::{CatalogBackend, WorkerMode, coded, make_planner_from_setup, start};
use model::statement::{Statement, StatementResult};
use request_handler::Client;
use std::net::SocketAddr;
use tokio::net::TcpListener;

unsafe extern "C" {
    fn coordinator_enable_debug_logging();
}

#[derive(Parser)]
#[command(name = "nes-coordinator")]
struct Args {
    /// Address and port of the HTTP API
    #[arg(long, value_name = "ADDRESS:PORT", default_value = "127.0.0.1:7373")]
    listen: SocketAddr,

    /// Enable debug logging
    #[arg(short = 'd', long)]
    debug: bool,
}

#[unsafe(no_mangle)]
pub extern "C" fn coordinator_main() -> i32 {
    let args = Args::parse();
    if args.debug {
        // SAFETY: the called function dereferences the global logger, which is null until the C++ entry point has set it up.
        // The entry point does that before it calls into Rust.
        unsafe { coordinator_enable_debug_logging() };
    }
    match run(&args) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("Error: {error:#}");
            1
        }
    }
}

#[tokio::main]
async fn run(args: &Args) -> anyhow::Result<()> {
    // The server binds the port before it starts the coordinator,
    // so a second instance on the same address exits before it opens the catalog.
    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("failed to bind {}", args.listen))?;
    let planner = make_planner_from_setup("", WorkerMode::Embedded).map_err(coded)?;
    let client = start(CatalogBackend::Memory, WorkerMode::Embedded, planner).await?;
    // The address is the planner's default host in embedded mode (`embeddedDefaultHost`),
    // so a source or sink without a host is placed on this worker.
    // Nothing listens on either address, because the worker runs in this process.
    let sql = "CREATE WORKER IF NOT EXISTS 'localhost:8080' SET ('localhost:9090' AS DATA)";
    client
        .send(Statement::Sql(sql.into()))
        .await
        .context("failed to register the embedded worker")?;
    let app = Router::new()
        .route("/sql", post(handle_sql))
        .with_state(client);

    // The test helpers parse this line to learn the address when the kernel chose the port.
    // The coordinator prints it after startup has finished, so the line also tells them that it is ready.
    // It is written with one call, so that a reader never sees a part of it.
    let ready = format!("listening on http://{}\n", listener.local_addr()?);
    eprint!("{ready}");
    axum::serve(listener, app).await?;
    Ok(())
}

async fn handle_sql(
    State(client): State<Client>,
    sql: String,
) -> Result<Json<StatementResult>, (StatusCode, String)> {
    client
        .send(Statement::Sql(sql))
        .await
        .map(Json)
        .map_err(|err| (StatusCode::BAD_REQUEST, format!("{err:#}")))
}
