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
use clap::{Parser, ValueEnum};
use coordinator_bridge::{CatalogBackend, WorkerMode, coded, make_planner_from_setup, start};
use http_api::serve;
use model::statement::Statement;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::signal::unix::{SignalKind, signal};

unsafe extern "C" {
    fn coordinator_enable_debug_logging();
}

/// Chosen without measurement.
/// Together with the 5 seconds for requests in flight it stays below the 10 seconds that `docker stop` waits.
const BLOCKING_TASK_GRACE: Duration = Duration::from_secs(3);

#[derive(Parser)]
#[command(name = "nes-coordinator")]
struct Args {
    /// Address and port of the HTTP API
    #[arg(long, value_name = "ADDRESS:PORT", default_value = "127.0.0.1:7373")]
    listen: SocketAddr,

    /// Where the coordinator's catalog is stored
    #[arg(long, value_enum, default_value_t = CatalogArg::Sqlite)]
    catalog: CatalogArg,

    /// Whether we run with a single embedded worker or (multiple) remote workers
    #[arg(long, value_enum, default_value_t = WorkerModeArg::Embedded)]
    worker_mode: WorkerModeArg,

    /// Enable debug logging
    #[arg(short = 'd', long)]
    debug: bool,
}

/// The values of `--catalog`.
/// The bridge's `CatalogBackend` and `WorkerMode` are shared cxx enums, for which cxx generates a struct with constants.
/// clap can derive `ValueEnum` only for a Rust enum, so each of the two options has a separate enum here.
#[derive(Clone, Copy, ValueEnum)]
enum CatalogArg {
    #[value(
        help = "An SQLite file in $XDG_STATE_HOME/nebulastream, or ~/.local/state/nebulastream if XDG_STATE_HOME is not set"
    )]
    Sqlite,
    Memory,
}

#[derive(Clone, Copy, ValueEnum)]
enum WorkerModeArg {
    #[value(help = "One worker inside the coordinator process, registered at startup")]
    Embedded,
    #[value(help = "Remote worker processes, registered with CREATE WORKER")]
    Remote,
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

fn run(args: &Args) -> anyhow::Result<()> {
    let runtime = Runtime::new().context("failed to create the runtime")?;
    let result = runtime.block_on(start_and_serve(args));
    // A dropped runtime waits without limit for blocking tasks, which here are planner calls and calls into the embedded worker.
    // The timeout bounds that wait, so a call that hangs cannot keep the process alive.
    runtime.shutdown_timeout(BLOCKING_TASK_GRACE);
    result
}

async fn start_and_serve(args: &Args) -> anyhow::Result<()> {
    // The port is bound before starting the coordinator.
    // A second instance that someone starts by mistake on the same address then exits,
    // before the coordinator attempts to reconcile queries that are already running/managed by the other coordinator.
    let listener = TcpListener::bind(args.listen)
        .await
        .with_context(|| format!("failed to bind {}", args.listen))?;
    let worker_mode = match args.worker_mode {
        WorkerModeArg::Embedded => WorkerMode::Embedded,
        WorkerModeArg::Remote => WorkerMode::Remote,
    };
    let planner = make_planner_from_setup("", worker_mode).map_err(coded)?;
    let catalog_backend = match args.catalog {
        CatalogArg::Sqlite => CatalogBackend::Sqlite,
        CatalogArg::Memory => CatalogBackend::Memory,
    };
    let client = start(catalog_backend, worker_mode, planner).await?;
    if worker_mode == WorkerMode::Embedded {
        // The address is the planner's default host in embedded mode (`embeddedDefaultHost`),
        // so a source or sink without a host is placed on this worker.
        // Nothing listens on either address, because the worker runs in this process.
        // After a restart, a persistent catalog already holds the worker, hence IF NOT EXISTS.
        let sql = "CREATE WORKER IF NOT EXISTS 'localhost:8080' SET ('localhost:9090' AS DATA)";
        client
            .send(Statement::Sql(sql.into()))
            .await
            .context("failed to register the embedded worker")?;
    }
    // The handlers are installed here and not inside the shutdown future.
    // A SIGTERM that arrives before that future is first polled would otherwise kill the process.
    let mut terminate = signal(SignalKind::terminate()).context("failed to listen for SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("failed to listen for SIGINT")?;

    // The test helpers parse this line to learn the address when the kernel chose the port.
    // The coordinator prints it after startup has finished, so the line also tells them that it is ready.
    // It is written with one call, so that a reader never sees a part of it.
    let ready = format!("listening on http://{}\n", listener.local_addr()?);
    eprint!("{ready}");
    // A signal ends only the HTTP server, which first finishes the requests in flight.
    // The coordinator stops no query: one on the embedded worker ends with the process, and one on a remote worker keeps running.
    serve(listener, client, async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
    .await?;
    Ok(())
}
