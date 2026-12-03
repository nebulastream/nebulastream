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

//! The coordinator accepts client requests and writes the resulting desired state into the catalog.
//! The controller updates the workers to match the catalog.
//!
//! [`run`] polls the `RequestHandler` and the controller concurrently.
//! Apart from the read-only worker launcher, the catalog is their only shared state.
//! They notify each other over two `watch` channels:
//!
//! ```text
//!    RequestHandler                                    Controller
//!           │── after every successful statement ──────────▶│
//!           │◀──────── after it writes a fragment's state ──│
//!           │                                               │
//!           └─ statements ──▶ catalog ◀── fragment states ──┘
//! ```
//!
//! With the first, the controller reads the catalog immediately, not at its next tick.
//! With the second, the request handler checks again whether a parked reply is ready.
//! The notifications contain no data, and a `watch` channel keeps only the latest one, so a burst of updates becomes one wake-up.
//!
//! A frontend sends its requests through a [`Client`].

// madsim's facade of tokio (Cargo.toml: madsim-tokio): tokio itself, or madsim's simulation under --cfg madsim. Named
// tokio here, as a rename in Cargo.toml would: a dependency called tokio would collide with the real tokio of other
// workspace crates in Bazel's crate_universe.
extern crate madsim_tokio as tokio;

mod client;
mod handler;

pub use client::{Client, EarlyTermination, WaitTimeout};
pub use handler::SqlPlanner;

use controller::worker_client::in_process::EmbeddedWorkerLauncher;
use handler::RequestHandler;
use model::database::Database;
use model::request::Request;
use model::worker;
use std::sync::Arc;
use tokio::sync::watch;
use tracing::{Instrument, info_span, warn};

/// Returns once every sender of `receiver` is dropped.
/// With a launcher the workers run in this process, otherwise they are remote.
/// Without a planner, every SQL statement fails.
pub async fn run(
    db: Database,
    planner: Option<Arc<dyn SqlPlanner>>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    receiver: async_channel::Receiver<Request>,
) {
    // Before the controller and the request handler start, so that the first placement already uses the reset states.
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
