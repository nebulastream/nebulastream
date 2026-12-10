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

use crate::buggify::buggify;
use crate::config::{MAX_FAILED_STATUS_REQUESTS, MIN_STARTING_DELAY, OBSERVATION_WRITE_INTERVAL};
use crate::fragment::calls::{Call, Cancelled, InFlightCalls};
use crate::fragment::transition::{Correction, reconcile};
use crate::status::{WorkerFragmentState, WorkerStatus};
use crate::worker_client::{CallError, WorkerClient};
use anyhow::Context;
use futures::FutureExt;
use futures::future::BoxFuture;
use model::database::Database;
use model::identifier::QueryFragmentId;
use model::query::query_fragment::{self, ManagedFragment, QueryFragmentTransition};
use model::worker::endpoint::NetworkAddr;
use model::worker::{self, DesiredWorkerState, WorkerState, WorkerTransition};
use sea_orm::{ActiveModelTrait, DbErr, EntityTrait, Unchanged};
use std::mem;
use std::ops::ControlFlow::{self, Break, Continue};
use std::time::Duration;
use tokio::sync::{OnceCell, watch};
use tokio::time::{Instant, sleep_until};
use tokio_retry2::Retry;
use tokio_retry2::strategy::FixedInterval;
use tracing::{debug, error, info, warn};

/// Keeps one worker and its fragments in line with the catalog.
pub(crate) struct WorkerLoop<T> {
    addr: NetworkAddr,
    connect: Box<dyn Fn() -> BoxFuture<'static, anyhow::Result<T>> + Send + Sync>,
    /// The loop keeps the client of a successful connect until it ends, so it launches an in-process worker once.
    client: OnceCell<T>,
    poll_interval: Duration,
    db: Database,
    state_tx: watch::Sender<()>,
    /// The `until` of the last status with every transition recorded, e.g.:
    ///     after 0,   status until 100, every record succeeds        -> after 100
    ///     after 100, status until 205, a record fails               -> after 100
    ///     a start finds the fragment already accepted by the worker -> after 0
    after: u64,
    observed_at: Option<Instant>,
    /// The delay before the next round while the worker lists a fragment that has started but does not run yet.
    starting_delay: Option<Duration>,
    in_flight: InFlightCalls,
}

impl<T: WorkerClient> WorkerLoop<T> {
    /// `poll_interval` also spaces the repeats of a failed status request and of a failed start.
    pub(crate) fn new<F: Future<Output = anyhow::Result<T>> + Send + 'static>(
        addr: NetworkAddr,
        connect: impl Fn() -> F + Send + Sync + 'static,
        poll_interval: Duration,
        db: Database,
        state_tx: watch::Sender<()>,
    ) -> Self {
        Self {
            in_flight: InFlightCalls::new(db.clone(), poll_interval),
            after: 0,
            observed_at: None,
            starting_delay: None,
            addr,
            connect: Box::new(move || connect().boxed()),
            client: OnceCell::new(),
            poll_interval,
            db,
            state_tx,
        }
    }

    /// Returns once the catalog-change sender is dropped, or once the worker's row is gone or records the worker as removed.
    pub(crate) async fn run(mut self, mut intent_rx: watch::Receiver<()>) {
        let mut next_round = Instant::now();
        loop {
            tokio::select! {
                changed = intent_rx.changed() => if changed.is_err() { return; },
                () = sleep_until(next_round) => {}
                Some(joined) = self.in_flight.join_next() => match joined {
                    Ok((Call::Start(id), result)) => self.finalize_start(id, result).await,
                    // The next round that still finds the fragment listed repeats a failed stop.
                    // A round after every stop would repeat it without pause while the worker is still stopping the fragment.
                    Ok((Call::Stop(_), _)) => continue,
                    // Only a runtime that shuts down cancels a call, so the calls of a further round would end the same way.
                    Err(Cancelled) => return,
                },
            }
            let begun = Instant::now();
            let Continue(starting) = self.run_round().await else {
                return;
            };
            next_round = begun + self.next_delay(starting);
        }
    }

    /// Returns whether the worker lists a fragment that has started but does not run yet.
    async fn run_round(&mut self) -> ControlFlow<(), bool> {
        if buggify() {
            return Continue(false);
        }
        let Ok(found) = worker::Entity::find_by_id(self.addr.clone())
            .one(&self.db)
            .await
            .inspect_err(|err| warn!(error = %err, "could not read the worker"))
        else {
            return Continue(false);
        };
        let Some(worker) = found else {
            return Break(());
        };
        if worker.desired_state == DesiredWorkerState::Removed
            && worker.current_state == WorkerState::Removed
        {
            info!("removed");
            return Break(());
        }
        // NOTE: Read the status before the managed rows.
        // An active fragment without a managed row then has a terminal row or none, and neither changes again.
        // The other order would stop a fragment that was created and started between the two reads.
        let status = self.get_status().await;
        if let Some(transition) = worker_transition(&worker, status.as_ref().map(|(_, s)| s)) {
            self.update_worker_state(&worker, transition).await;
        }
        let Some((client, status)) = status else {
            return Continue(false);
        };
        self.reconcile_fragments(&client, &status).await;
        Continue(
            status
                .fragments
                .values()
                .any(|fragment| matches!(fragment, WorkerFragmentState::Started)),
        )
    }

    /// A client can wait until a fragment runs, and only a status shows when the worker has set the fragment up after its start.
    /// So while a fragment has started but does not run yet, the rounds come sooner and back off to the poll interval.
    /// For example, with a poll interval of 5 s: 50 ms, 100 ms, 200 ms, ..., 3.2 s, 5 s.
    fn next_delay(&mut self, starting: bool) -> Duration {
        self.starting_delay = starting.then(|| {
            self.starting_delay
                .map_or(MIN_STARTING_DELAY, |delay| delay * 2)
                .min(self.poll_interval)
        });
        self.starting_delay.unwrap_or(self.poll_interval)
    }

    /// Repeats a failed request or connect after one poll interval, and returns `None` once several in a row failed.
    async fn get_status(&self) -> Option<(T, WorkerStatus)> {
        let delays = FixedInterval::new(self.poll_interval).take(MAX_FAILED_STATUS_REQUESTS - 1);
        let request = || async {
            let client = self
                .client
                .get_or_try_init(|| (self.connect)())
                .await
                .context("connect failed")?;
            Ok((client.clone(), client.get_status(self.after).await?.into()))
        };
        Retry::spawn_notify(delays, request, |err, _| {
            warn!(error = %format_args!("{err:#}"), "status request failed");
        })
        .await
        .ok()
    }

    /// A later round derives the transition again after a failed write.
    async fn update_worker_state(&self, worker: &worker::Model, transition: WorkerTransition) {
        let mut updated: worker::ActiveModel = worker.clone().into();
        updated.apply_transition(transition);
        if buggify() {
            warn!("buggify: worker update failed");
            return;
        }
        info!(?transition, "worker");
        if let Err(err) = updated.update(&self.db).await {
            warn!(error = %err, "failed to update worker");
            return;
        }
        // A wait on a fragment of this worker can depend on the worker's state.
        let _ = self.state_tx.send(());
    }

    async fn reconcile_fragments(&mut self, client: &T, status: &WorkerStatus) {
        let Ok(managed) = query_fragment::Entity::get_managed(&self.db, &self.addr)
            .await
            .inspect_err(|err| warn!(error = %err, "could not load the managed fragments"))
        else {
            return;
        };
        let previous = mem::replace(&mut self.after, status.until);
        for correction in reconcile(status, &managed) {
            match correction {
                Correction::Start(id) => self.in_flight.spawn(client, Call::Start(id)),
                Correction::Stop(id) => self.in_flight.spawn(client, Call::Stop(id)),
                // A termination that was not recorded must stay in the next status.
                Correction::Record(id, transition) => {
                    if self.record(id, transition).await.is_err() {
                        self.after = previous;
                    }
                }
            }
        }
        self.mark_observed(status, &managed).await;
    }

    /// Fails the fragment in the catalog, unless the start succeeded or an earlier start already reached the worker.
    async fn finalize_start(&mut self, id: QueryFragmentId, result: Result<(), CallError>) {
        match result {
            // The new fragment needs the short delays from the beginning, even if another fragment is still starting.
            Ok(()) => self.starting_delay = None,
            // An earlier start reached the worker, but its reply was lost.
            // The status did not list the fragment, so it may have terminated before the requested time of that status.
            // The next status lists every termination again when requested from zero.
            Err(CallError::AlreadyExists) => self.after = 0,
            Err(CallError::Transient(err) | CallError::Permanent(err)) => {
                error!(fragment = %id, error = %err, "start failed, failing the fragment");
                // A status never lists a failed start, so a lost write leads to a new start in the next round.
                let _ = self
                    .record(id, QueryFragmentTransition::failed_now(err))
                    .await;
            }
        }
    }

    /// Does not repeat a failed write, because a later round leads to the same write again.
    async fn record(
        &self,
        id: QueryFragmentId,
        transition: QueryFragmentTransition,
    ) -> Result<(), DbErr> {
        debug!(fragment = %id, ?transition, "record");
        let mut update = query_fragment::ActiveModel {
            id: Unchanged(id),
            ..Default::default()
        };
        update.apply_transition(transition);
        let written = if buggify() {
            Err(DbErr::Custom("buggify: write failed".to_string()))
        } else {
            update.update(&self.db).await
        };
        written.inspect_err(|err| {
            warn!(fragment = %id, error = %err, "could not record the fragment state");
        })?;
        // The simulation drops some wake-ups, so it checks that the periodic poll alone advances every watcher.
        if !buggify() {
            let _ = self.state_tx.send(());
        }
        Ok(())
    }

    /// Records the current time as the last observation of each running fragment, at most once per observation write interval.
    /// A request that waits for fresh state compares this time with its submission.
    async fn mark_observed(&mut self, status: &WorkerStatus, managed: &[ManagedFragment]) {
        if self
            .observed_at
            .is_some_and(|at| at.elapsed() < OBSERVATION_WRITE_INTERVAL)
        {
            return;
        }
        let running: Vec<QueryFragmentId> = managed
            .iter()
            .map(|row| row.id)
            .filter(|id| {
                matches!(
                    status.fragments.get(id),
                    Some(WorkerFragmentState::Running { .. })
                )
            })
            .collect();
        if running.is_empty() {
            return;
        }
        self.observed_at = Some(Instant::now());
        if let Err(err) = query_fragment::Entity::mark_observed(&self.db, running).await {
            warn!(error = %err, "could not mark the running fragments as observed");
            return;
        }
        let _ = self.state_tx.send(());
    }
}

/// Returns `None` while the worker's state stays.
///
/// ```text
///             replies
/// Pending ───────────────▶ Active
///    │                     ▲    │
///    │             replies │    │ no reply
///    │                     │    ▼
///    └─── no reply ──────▶ Unreachable
/// ```
///
/// A worker that is to be removed moves from any state to Removed when it lists no live fragment or does not reply.
fn worker_transition(
    worker: &worker::Model,
    status: Option<&WorkerStatus>,
) -> Option<WorkerTransition> {
    let transition = match (worker.desired_state, status) {
        (DesiredWorkerState::Active, None) => Some(WorkerTransition::Unreachable),
        (DesiredWorkerState::Active, Some(_)) => Some(WorkerTransition::Active),
        // The removal of a worker that does not reply completes, and its fragments may keep running.
        (DesiredWorkerState::Removed, None) => Some(WorkerTransition::Removed),
        // The removal fails the worker's fragments in the catalog,
        // so each fragment still in the worker's status is stopped as unmanaged, and the removal waits for those stops.
        (DesiredWorkerState::Removed, Some(status)) => status
            .fragments
            .values()
            .all(|fragment| matches!(fragment, WorkerFragmentState::Terminated { .. }))
            .then_some(WorkerTransition::Removed),
    };
    transition.filter(|transition| transition.get_state() != worker.current_state)
}

#[cfg(all(test, not(madsim)))]
mod tests {
    use super::*;
    use crate::worker_client::remote::worker_rpc_service::WorkerStatusResponse;
    use crate::worker_client::remote::worker_rpc_service::nes::{
        SerializableQueryId, SerializableQueryPlan,
    };
    use crate::worker_client::remote::worker_rpc_service::worker_status_response::ActiveQuery;
    use model::Execute;
    use model::name::Identifier;
    use model::query;
    use model::query::query_fragment::QueryFragmentState;
    use model::worker::CreateWorker;
    use prost::Message;
    use sea_orm::ActiveValue::Set;
    use std::sync::{Arc, Mutex};

    /// Lists a fragment as running from the second status request after its start.
    #[derive(Clone, Default)]
    struct SetupAfterStart {
        /// The started fragment's id, and how many status requests listed it.
        started: Arc<Mutex<Option<(i64, u32)>>>,
    }

    impl WorkerClient for SetupAfterStart {
        async fn start(&self, plan: SerializableQueryPlan) -> Result<(), CallError> {
            let id = plan.query_id.expect("a start without an id").id;
            *self.started.lock().unwrap() = Some((id, 0));
            Ok(())
        }

        async fn stop(&self, _: QueryFragmentId) -> Result<(), CallError> {
            Ok(())
        }

        async fn get_status(&self, _: u64) -> anyhow::Result<WorkerStatusResponse> {
            let mut started = self.started.lock().unwrap();
            let active = started.as_mut().map(|(id, listed)| {
                *listed += 1;
                ActiveQuery {
                    query_id: Some(SerializableQueryId { id: *id }),
                    started_unix_timestamp_in_milli_seconds: (*listed > 1).then_some(1),
                }
            });
            Ok(WorkerStatusResponse {
                active_queries: active.into_iter().collect(),
                until_unix_timestamp_in_milli_seconds: 1,
                ..Default::default()
            })
        }
    }

    /// The status right after the start lists the fragment as started,
    /// so without the short delays the catalog would record it as running one poll interval later.
    #[tokio::test]
    async fn running_is_recorded_soon_after_the_start() -> anyhow::Result<()> {
        let db = Database::for_test().await;
        let addr = NetworkAddr::new("worker", 8080)?;
        CreateWorker {
            host_addr: addr.clone(),
            data_addr: NetworkAddr::new("worker", 9090)?,
            max_operators: None,
            peers: vec![],
            config: serde_json::Value::Null,
            if_not_exists: false,
        }
        .execute(&db)
        .await?;
        let query = query::ActiveModel {
            name: Set(Identifier::parse("q")?),
            sql: Set(String::new()),
            global_plan: Set(vec![]),
            ..Default::default()
        }
        .insert(&db)
        .await?;
        let fragment = query_fragment::ActiveModel {
            query_id: Set(query.id),
            host_addr: Set(addr.clone()),
            plan: Set(SerializableQueryPlan::default().encode_to_vec()),
            num_operators: Set(1),
            ..Default::default()
        }
        .insert(&db)
        .await?;

        let (intent_tx, intent_rx) = watch::channel(());
        let (state_tx, mut state_rx) = watch::channel(());
        let client = SetupAfterStart::default();
        let connect = move || {
            let client = client.clone();
            async move { anyhow::Ok(client) }
        };
        let worker_loop =
            WorkerLoop::new(addr, connect, Duration::from_secs(60), db.clone(), state_tx);
        let running = tokio::spawn(worker_loop.run(intent_rx));

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let row = query_fragment::Entity::find_by_id(fragment.id)
                    .one(&db)
                    .await?;
                if row.is_some_and(|row| row.current_state == QueryFragmentState::Running) {
                    return anyhow::Ok(());
                }
                state_rx.changed().await?;
            }
        })
        .await
        .context("the fragment is not recorded as running")??;
        drop(intent_tx);
        running.await?;
        Ok(())
    }
}
