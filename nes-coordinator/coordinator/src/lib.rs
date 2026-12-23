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

//! The request handler records the desired state in the catalog.
//! The controller updates the workers to match it and records their observed state.
//!
//! Both tasks read the latest state from the catalog, so a single notification can cover several changes.
//!
//! ```text
//!    Request handler                                  Controller
//!           │── after every successful statement ──────────▶│
//!           │◀── after a worker or fragment state change ───│
//! ```
//!
//! The controller can reconcile changes before its next poll.
//! The request handler can check whether a parked reply is ready.

use controller::worker_client::in_process::EmbeddedWorkerLauncher;
use model::database::Database;
use model::request::Request;
use model::worker;
use request_handler::{RequestHandler, SqlPlanner};
use std::sync::Arc;
use tokio::sync::watch;
use tracing::{Instrument, info_span, warn};

/// Runs the request handler and controller concurrently until either exits.
///
/// Dropping the last client lets the handler finish after it processes queued requests.
/// A launcher starts workers in this process.
/// Without one, the controller connects to remote workers.
/// Without a planner, SQL statements fail and callers must submit typed requests.
pub async fn run(
    db: Database,
    planner: Option<Arc<dyn SqlPlanner>>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    receiver: async_channel::Receiver<Request>,
) {
    // Reset workers before the first placement so a previous outage cannot exclude them.
    if let Err(err) = worker::Entity::reset_unreachable(&db).await {
        warn!(error = %err, "failed to reset unreachable workers");
    }
    let (intent_tx, intent_rx) = watch::channel(());
    let (state_tx, state_rx) = watch::channel(());

    let controller = controller::run(db.clone(), intent_rx, state_tx, launcher.clone());
    let handler = RequestHandler::new(receiver, db, intent_tx, state_rx, planner, launcher);

    tokio::select! {
        () = controller.instrument(info_span!("controller")) => {}
        () = handler.run().instrument(info_span!("request_handler")) => {}
    }
}
