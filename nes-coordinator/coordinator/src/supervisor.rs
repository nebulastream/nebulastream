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

use crate::Config;
use model::request::Request;
use request_handler::RequestHandler;
use tokio::sync::{mpsc, watch};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info_span};

pub(super) async fn run(config: Config, receiver: mpsc::Receiver<Request>) {
    let Config {
        db,
        planner,
        launcher,
        grpc_listener,
    } = config;
    let (intent_tx, intent_rx) = watch::channel(());
    let (state_tx, state_rx) = watch::channel(());
    let shutdown = CancellationToken::new();

    let controller = controller::run(
        db.clone(),
        intent_rx,
        state_tx,
        launcher.clone(),
        shutdown.clone(),
        grpc_listener.map(|listener| (listener, intent_tx.clone())),
    );
    let handler = RequestHandler::new(receiver, db, intent_tx, state_rx, planner, launcher);

    // Waiting for the intent channel to close would let any extra sender keep the controller running.
    let requests = async move {
        handler.run().await;
        shutdown.cancel();
    };
    tokio::join!(
        controller.instrument(info_span!("controller")),
        requests.instrument(info_span!("request_handler")),
    );
}
