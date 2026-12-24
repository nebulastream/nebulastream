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

//! Start a coordinator and submit statements through a cloneable handle.

mod handle;
mod supervisor;

use anyhow::Result;
use controller::worker_client::in_process::EmbeddedWorkerLauncher;
use model::database::Database;
use model::worker;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tracing::warn;

pub use handle::{EarlyTermination, Handle, WaitTimeout};
pub use request_handler::SqlPlanner;

/// The catalog and the services that the host provides.
///
/// A launcher starts workers in this process.
/// Without one, the controller connects to remote workers.
/// Without a planner, callers must submit typed statements.
pub struct Config {
    pub db: Database,
    pub planner: Option<Arc<dyn SqlPlanner>>,
    pub launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    /// Only the standalone coordinator accepts registrations from remote workers.
    pub grpc_listener: Option<TcpListener>,
}

// Bound the backlog while the handler waits on a worker.
// The capacity is an estimate.
const REQUEST_QUEUE_CAPACITY: usize = 64;

/// Starts the coordinator on the current runtime.
/// After the last handle is dropped, the coordinator finishes queued requests and stops.
pub async fn start(config: Config) -> Result<Handle> {
    start_with_capacity(config, REQUEST_QUEUE_CAPACITY).await
}

async fn start_with_capacity(config: Config, capacity: usize) -> Result<Handle> {
    anyhow::ensure!(
        config.launcher.is_none() || config.grpc_listener.is_none(),
        "worker registration requires remote mode"
    );
    // Reset workers before the first placement so a previous outage cannot exclude them.
    if let Err(err) = worker::Entity::reset_unreachable(&config.db).await {
        warn!(error = %err, "failed to reset unreachable workers");
    }
    let (sender, receiver) = mpsc::channel(capacity);
    let task = tokio::spawn(supervisor::run(config, receiver));
    Ok(Handle::new(sender, task))
}

#[cfg(feature = "testing")]
pub mod testing {
    use super::*;
    use model::request::Request;

    pub async fn start(config: Config, capacity: usize) -> Result<Handle> {
        start_with_capacity(config, capacity).await
    }

    pub fn channel() -> (Handle, mpsc::Receiver<Request>) {
        let (sender, receiver) = mpsc::channel(1);
        (Handle::new(sender, std::future::pending()), receiver)
    }
}
