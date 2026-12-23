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

use crate::config::{EMBEDDED_STATUS_INTERVAL, POLL_INTERVAL, REMOTE_STATUS_INTERVAL};
use crate::task_map::TaskMap;
use crate::worker_client::in_process::{self, EmbeddedWorkerLauncher};
use crate::worker_client::remote;
use crate::worker_loop::WorkerLoop;
use model::database::Database;
use model::worker;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, info, info_span, warn};

mod buggify;
mod config;
mod fragment {
    pub(crate) mod calls;
    pub(crate) mod transition;
}
#[cfg(not(madsim))]
mod registration;
mod status;
mod task_map;
mod version;
pub mod worker_client;
mod worker_loop;

pub use version::get_worker_versions;

#[allow(
    clippy::pedantic,
    clippy::nursery,
    clippy::result_large_err,
    reason = "generated code"
)]
pub mod rpc {
    pub mod nes {
        tonic::include_proto!("nes");
    }
    tonic::include_proto!("_");
}

/// Reconciles each managed worker until shutdown and accepts remote joins if the caller provides a listener.
///
/// Every worker runs in this process if `launcher` is set, and the loops reach it over gRPC otherwise.
/// `intent_rx` signals that the catalog may have changed.
/// The loops signal `state_tx` whenever observed state advances, so a watcher need not wait for its next poll.
/// A worker loop's panic propagates to the caller, except under madsim.
pub async fn run(
    db: Database,
    intent_rx: watch::Receiver<()>,
    state_tx: watch::Sender<()>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    shutdown: CancellationToken,
    registration: Option<(TcpListener, watch::Sender<()>)>,
) {
    // The simulator's gRPC transport cannot serve a pre-bound socket.
    #[cfg(madsim)]
    assert!(registration.is_none());
    #[cfg(not(madsim))]
    if let Some((listener, intent_tx)) = registration {
        tokio::join!(
            registration::serve(listener, db.clone(), intent_tx, shutdown.clone()),
            reconcile(db, intent_rx, state_tx, launcher, shutdown),
        );
        return;
    }
    reconcile(db, intent_rx, state_tx, launcher, shutdown).await;
}

async fn reconcile(
    db: Database,
    mut intent_rx: watch::Receiver<()>,
    state_tx: watch::Sender<()>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    shutdown: CancellationToken,
) {
    info!("starting");
    // Two loops for the same worker could issue conflicting commands.
    let mut loops = TaskMap::new();
    let mut poll = tokio::time::interval(POLL_INTERVAL);
    loop {
        tokio::select! {
            biased;
            () = shutdown.cancelled() => break,
            Some((name, result)) = loops.join_next() => {
                result.unwrap_or_else(|_| panic!("worker loop for {name} cancelled before shutdown"));
                // The last scan may have skipped a new registration while the old loop was stopping.
                intent_rx.mark_changed();
                continue;
            }
            Ok(()) = intent_rx.changed() => {}
            _ = poll.tick() => {}
        }
        let workers = worker::Entity::get_managed(&db)
            .await
            .inspect_err(|err| warn!(error = %err, "failed to fetch workers"))
            .unwrap_or_default();
        for worker in workers {
            if let Some(launcher) = &launcher {
                loops.spawn_if_absent(worker.name.clone(), |name| {
                    let span = info_span!("embedded_worker", worker = %name);
                    let launcher = launcher.clone();
                    let connect = move || in_process::connect(launcher.clone(), worker.clone());
                    let task = WorkerLoop::new(
                        name,
                        connect,
                        EMBEDDED_STATUS_INTERVAL,
                        db.clone(),
                        state_tx.clone(),
                    );
                    task.run(intent_rx.clone(), shutdown.clone())
                        .instrument(span)
                });
            } else if let Some(addr) = worker.host_addr {
                loops.spawn_if_absent(worker.name, |name| {
                    let span = info_span!("remote_worker", worker = %name, %addr);
                    let connect = move || remote::connect(addr.clone());
                    let task = WorkerLoop::new(
                        name,
                        connect,
                        REMOTE_STATUS_INTERVAL,
                        db.clone(),
                        state_tx.clone(),
                    );
                    task.run(intent_rx.clone(), shutdown.clone())
                        .instrument(span)
                });
            } else {
                warn!(worker = %worker.name, "remote worker has no control address");
            }
        }
    }
    loops.join_all().await;
}
