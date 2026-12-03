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

//! Reconciliation: one loop per worker that moves the worker and its fragments toward their desired state in the catalog.
//! The catalog is the only authority, so a restart resumes from the catalog state of the previous process.
//!
//! The loops are level-triggered: a periodic tick re-reads the catalog, so a missed wake-up only delays the reaction until the next tick.
//! Watch channels coalesce change signals into wake-ups, which lower latency.

// madsim's facade of tokio (Cargo.toml: madsim-tokio): tokio itself, or madsim's simulation under --cfg madsim. Named
// tokio here, as a rename in Cargo.toml would: a dependency called tokio would collide with the real tokio of other
// workspace crates in Bazel's crate_universe.
extern crate madsim_tokio as tokio;

use crate::config::{EMBEDDED_STATUS_INTERVAL, POLL_INTERVAL, REMOTE_STATUS_INTERVAL};
use crate::worker_client::in_process::{self, EmbeddedWorkerLauncher};
use crate::worker_client::remote;
use crate::worker_loop::WorkerLoop;
use model::database::Database;
use model::worker;
use model::worker::endpoint::NetworkAddr;
use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing::{Instrument, info, info_span, warn};

mod buggify;
mod config;
mod fragment {
    pub(crate) mod calls;
    pub(crate) mod transition;
}
mod join_set;
mod status;
mod version;
pub mod worker_client;
mod worker_loop;

pub use version::get_worker_versions;

/// Runs one loop per managed worker until the caller drops the sender of `intent_rx`.
///
/// Every worker runs in this process if `launcher` is set, and the loops reach it over gRPC otherwise.
/// `intent_rx` signals that the catalog may have changed.
/// The loops signal `state_tx` whenever observed state advances, so a watcher need not wait for its next poll.
/// A worker loop's panic propagates to the caller, except under madsim.
pub async fn run(
    db: Database,
    mut intent_rx: watch::Receiver<()>,
    state_tx: watch::Sender<()>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
) {
    info!("starting");
    // A worker gets a new loop only once its old one finished, so no worker has two loops.
    let mut loops: HashMap<NetworkAddr, JoinHandle<()>> = HashMap::new();
    let mut poll = tokio::time::interval(POLL_INTERVAL);
    loop {
        tokio::select! {
            change = intent_rx.changed() => if change.is_err() { return; },
            _ = poll.tick() => {}
        }
        for (addr, task) in loops.extract_if(|_, task| task.is_finished()) {
            if let Err(err) = task.await {
                // A madsim join error has no panic payload.
                #[cfg(not(madsim))]
                if err.is_panic() {
                    std::panic::resume_unwind(err.into_panic());
                }
                warn!(%addr, error = %err, "worker loop failed");
            }
        }
        let workers = worker::Entity::get_managed(&db)
            .await
            .inspect_err(|err| warn!(error = %err, "failed to fetch workers"))
            .unwrap_or_default();
        for worker in workers {
            let Entry::Vacant(slot) = loops.entry(worker.host_addr.clone()) else {
                continue;
            };
            let (addr, db, state_tx) = (slot.key().clone(), db.clone(), state_tx.clone());
            if let Some(launcher) = launcher.clone() {
                let span = info_span!("embedded_worker", addr = %addr);
                let connect = move || in_process::connect(launcher.clone(), worker.clone());
                let task = WorkerLoop::new(addr, connect, EMBEDDED_STATUS_INTERVAL, db, state_tx);
                slot.insert(tokio::spawn(task.run(intent_rx.clone()).instrument(span)));
            } else {
                let span = info_span!("remote_worker", addr = %addr);
                let connect = move || remote::connect(worker.host_addr.clone());
                let task = WorkerLoop::new(addr, connect, REMOTE_STATUS_INTERVAL, db, state_tx);
                slot.insert(tokio::spawn(task.run(intent_rx.clone()).instrument(span)));
            }
        }
    }
}
