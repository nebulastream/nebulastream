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
use clap::Parser;
use coordinator_bridge::{CatalogBackend, WorkerMode, coded, make_planner_from_args, start};
use http_api::serve;
use std::net::SocketAddr;
use std::panic::resume_unwind;
use std::thread;
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::signal::unix::{SignalKind, signal};

unsafe extern "C" {
    fn coordinator_enable_debug_logging();
}

/// Serve SQL over HTTP and accept worker registrations over gRPC with a file-backed SQLite catalog.
///
/// JSON results use the catalog's internal format for schemas and connector settings.
/// This format may change between releases.
#[derive(Parser)]
// Allow `docker run` to override the listen address in the image entrypoint.
#[command(name = "nes-coordinator", args_override_self = true)]
struct Args {
    /// Address and port of the HTTP API
    #[arg(
        long,
        alias = "listen",
        value_name = "ADDRESS:PORT",
        default_value = "127.0.0.1:7373"
    )]
    http_listen: SocketAddr,

    /// Address and port for worker registration over gRPC
    #[arg(long, value_name = "ADDRESS:PORT", default_value = "127.0.0.1:7374")]
    grpc_listen: SocketAddr,

    /// Enable debug logging
    #[arg(short = 'd', long)]
    debug: bool,

    /// Optimizer options, e.g. `-- --optimizer.join_strategy=HASH_JOIN`
    #[arg(last = true, value_name = "--NAME=VALUE")]
    options: Vec<String>,
}

#[unsafe(no_mangle)]
pub extern "C" fn coordinator_main() -> i32 {
    let args = Args::parse();
    if args.debug {
        // SAFETY: the called function dereferences the global logger, which is null until the C++ entry point has set it up.
        // The entry point does that before it calls into Rust.
        unsafe { coordinator_enable_debug_logging() };
    }
    // The runtime runs on a second thread, and the main thread waits for it in a join.
    // Linux delivers SIGTERM to the main thread, and ThreadSanitizer runs the handler only when that thread next calls libc.
    // A main thread inside the runtime sleeps without a libc call, so a ThreadSanitizer build would never stop.
    // The join is a libc call, and the handler runs during it.
    let result = thread::scope(|scope| scope.spawn(|| run(&args)).join());
    match result.unwrap_or_else(|panic| resume_unwind(panic)) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("Error: {error:#}");
            1
        }
    }
}

fn run(args: &Args) -> anyhow::Result<()> {
    let runtime = Runtime::new().context("failed to create the runtime")?;
    runtime.block_on(start_and_serve(args))
}

async fn start_and_serve(args: &Args) -> anyhow::Result<()> {
    // Bind first so a second instance on the same address exits before it can change the catalog.
    let http_listener = TcpListener::bind(args.http_listen)
        .await
        .with_context(|| format!("failed to bind {}", args.http_listen))?;
    let grpc_listener = TcpListener::bind(args.grpc_listen)
        .await
        .with_context(|| format!("failed to bind {}", args.grpc_listen))?;
    let http_addr = http_listener.local_addr()?;
    let grpc_addr = grpc_listener.local_addr()?;
    let planner = make_planner_from_args(&args.options).map_err(coded)?;
    // SIGTERM can arrive before the first poll of the shutdown future, so install the handlers now.
    let mut terminate = signal(SignalKind::terminate()).context("failed to listen for SIGTERM")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("failed to listen for SIGINT")?;

    let coordinator = start(
        CatalogBackend::Sqlite,
        WorkerMode::Remote,
        planner,
        Some(grpc_listener),
    )
    .await?;

    // Test helpers read the bound ports as soon as the HTTP line signals readiness.
    // Print both lines in one call with the gRPC address first.
    let ready = format!("listening on grpc://{grpc_addr}\nlistening on http://{http_addr}\n");
    eprint!("{ready}");
    // Remote workers keep running their queries after the HTTP server shuts down.
    serve(http_listener, coordinator, async move {
        tokio::select! {
            _ = terminate.recv() => {}
            _ = interrupt.recv() => {}
        }
    })
    .await
}
