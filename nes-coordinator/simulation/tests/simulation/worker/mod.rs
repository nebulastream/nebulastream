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

//! Fake gRPC worker for the simulation.
//! It accepts a start or a stop in the handler and applies it later in a background task, like a real worker,
//! so the controller can read a fragment's status between the reply and the state change.

pub mod tests;

use controller::worker_client::remote::worker_rpc_service::nes::SerializableQueryId;
use controller::worker_client::remote::worker_rpc_service::worker_rpc_service_server::WorkerRpcService;
pub use controller::worker_client::remote::worker_rpc_service::worker_rpc_service_server::WorkerRpcServiceServer;
use controller::worker_client::remote::worker_rpc_service::worker_status_response::{
    ActiveQuery, TerminatedQuery,
};
use controller::worker_client::remote::worker_rpc_service::{
    QueryMetrics, QueryState, QueryStatusReply, QueryStatusRequest, StartQueryReply,
    StartQueryRequest, StopQueryRequest, SubscribeWorkerStatusRequest, VersionResponse,
    WorkerStatusRequest, WorkerStatusResponse, WorkerStatusUpdate,
};
use madsim::buggify::buggify;
use madsim::rand::{Rng, thread_rng};
use std::collections::{HashMap, hash_map::Entry};
use std::sync::{Arc, RwLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tonic::{Request, Response, Status};
use tracing::{debug, instrument};

type Fragments = Arc<RwLock<HashMap<i64, Fragment>>>;

// The simulator only switches tasks at an await, so a state change without these waits would happen at the same instant as the reply.
// The start bound covers two of the controller's status reads of a fragment.
const MAX_START_DELAY: Duration = Duration::from_secs(10);
const MAX_RUNNING_DELAY: Duration = Duration::from_secs(2);
const MAX_STOP_DELAY: Duration = Duration::from_secs(2);

/// The upper part of the delay range exceeds the controller's deadline for one call,
/// so the controller repeats a call that may already have taken effect.
async fn inject_delay() {
    if buggify() {
        tokio::time::sleep(Duration::from_millis(thread_rng().gen_range(1000..=4000))).await;
    }
}

async fn inject_error_or_delay() -> Result<(), Status> {
    if buggify() {
        return Err(Status::unavailable("buggify"));
    }
    inject_delay().await;
    Ok(())
}

pub fn extract_fragment_id(req_id: Option<&SerializableQueryId>) -> i64 {
    req_id
        .and_then(SerializableQueryId::get_fragment_id)
        .expect("a query id without a fragment id")
}

/// The fake worker never fails a fragment.
#[derive(Default)]
struct Fragment {
    state: QueryState,
    running_at: Option<u64>,
    stopped_at: Option<u64>,
}

fn current_timestamp_ms() -> u64 {
    let since_epoch = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since_epoch.as_millis()).unwrap_or(u64::MAX)
}

/// A fragment outside the `from` states stays as it is, so a delayed start cannot undo a stop.
fn advance(fragments: &Fragments, id: i64, from: &[QueryState], to: QueryState) -> bool {
    let mut map = fragments.write().unwrap();
    let Some(fragment) = map.get_mut(&id).filter(|f| from.contains(&f.state)) else {
        return false;
    };
    fragment.state = to;
    let now = Some(current_timestamp_ms());
    match to {
        QueryState::Running => fragment.running_at = now,
        QueryState::Stopped => fragment.stopped_at = now,
        _ => {}
    }
    debug!("fragment {id} is {to:?}");
    true
}

/// The fragments are in memory, so a restarted worker has none.
#[derive(Default)]
pub struct WorkerService {
    fragments: Fragments,
}

#[tonic::async_trait]
impl WorkerRpcService for WorkerService {
    #[instrument(skip(self, request))]
    async fn start_query(
        &self,
        request: Request<StartQueryRequest>,
    ) -> Result<Response<StartQueryReply>, Status> {
        inject_error_or_delay().await?;
        let plan = request.get_ref().query_plan.as_ref();
        let id = extract_fragment_id(plan.and_then(|plan| plan.query_id.as_ref()));

        // The worker rejects every repeated start, so a late repeat cannot restart a stopped fragment.
        if let Entry::Vacant(slot) = self.fragments.write().unwrap().entry(id) {
            slot.insert(Fragment::default());
            debug!("registered fragment {id}");
        } else {
            debug!("fragment {id} already exists, rejecting");
            return Err(Status::already_exists(format!(
                "fragment {id} already registered"
            )));
        }

        let fragments = self.fragments.clone();
        let start_delay = MAX_START_DELAY.mul_f64(thread_rng().gen_range(0.0..1.0));
        let running_delay = MAX_RUNNING_DELAY.mul_f64(thread_rng().gen_range(0.0..1.0));
        tokio::spawn(async move {
            use QueryState::{Registered, Running, Started};
            tokio::time::sleep(start_delay).await;
            if !advance(&fragments, id, &[Registered], Started) {
                return;
            }
            tokio::time::sleep(running_delay).await;
            advance(&fragments, id, &[Started], Running);
        });

        inject_delay().await;

        Ok(Response::new(StartQueryReply {
            query_id: Some(SerializableQueryId { id }),
        }))
    }

    #[instrument(skip(self), fields(query_id = extract_fragment_id(request.get_ref().query_id.as_ref())))]
    async fn stop_query(&self, request: Request<StopQueryRequest>) -> Result<Response<()>, Status> {
        inject_delay().await;
        let id = extract_fragment_id(request.get_ref().query_id.as_ref());

        // A stop of an unknown fragment fails, because a start with an unknown outcome can still create the fragment afterwards.
        let Some(state) = self.fragments.read().unwrap().get(&id).map(|f| f.state) else {
            return Err(Status::not_found(format!("fragment {id} not found")));
        };
        if state == QueryState::Stopped {
            debug!("fragment {id} already stopped, ignoring");
            return Ok(Response::new(()));
        }

        // A real worker accepts a stop although its engine can still drop that stop,
        // for example while the fragment is compiling, so the fragment keeps running after the reply.
        if buggify() {
            debug!("buggify: dropping the stop of fragment {id}");
            return Ok(Response::new(()));
        }

        let fragments = self.fragments.clone();
        let stop_delay = MAX_STOP_DELAY.mul_f64(thread_rng().gen_range(0.0..1.0));
        tokio::spawn(async move {
            use QueryState::{Registered, Running, Started, Stopped};
            tokio::time::sleep(stop_delay).await;
            advance(&fragments, id, &[Registered, Started, Running], Stopped);
        });

        inject_delay().await;
        Ok(Response::new(()))
    }

    #[instrument(skip(self), fields(query_id = extract_fragment_id(request.get_ref().query_id.as_ref())))]
    async fn request_query_status(
        &self,
        request: Request<QueryStatusRequest>,
    ) -> Result<Response<QueryStatusReply>, Status> {
        inject_error_or_delay().await?;
        let id = extract_fragment_id(request.get_ref().query_id.as_ref());
        let fragments = self.fragments.read().unwrap();
        let fragment = fragments
            .get(&id)
            .ok_or_else(|| Status::not_found(format!("fragment {id} not found")))?;
        debug!("fragment {id} reported as {:?}", fragment.state);

        Ok(Response::new(QueryStatusReply {
            query_id: Some(SerializableQueryId { id }),
            state: fragment.state.into(),
            metrics: Some(QueryMetrics {
                start_unix_time_in_ms: None,
                running_unix_time_in_ms: fragment.running_at,
                stop_unix_time_in_ms: fragment.stopped_at,
                error: None,
            }),
        }))
    }

    #[instrument(skip(self))]
    async fn request_status(
        &self,
        request: Request<WorkerStatusRequest>,
    ) -> Result<Response<WorkerStatusResponse>, Status> {
        inject_error_or_delay().await?;
        let after = request.get_ref().after_unix_timestamp_in_milli_seconds;
        let fragments = self.fragments.read().unwrap();

        // NOTE: Like the real worker, the status lists every active fragment, registered ones included,
        // and a stopped fragment only if it stopped at or after the requested time.
        // For a request after 100: Registered is listed, Running since 90 is listed with 90,
        // Stopped at 120 is listed, and Stopped at 90 is left out.
        let mut active_queries = Vec::new();
        let mut terminated_queries = Vec::new();
        for (&id, fragment) in fragments.iter() {
            let query_id = Some(SerializableQueryId { id });
            match (fragment.state, fragment.stopped_at) {
                (QueryState::Registered | QueryState::Started | QueryState::Running, _) => {
                    active_queries.push(ActiveQuery {
                        query_id,
                        started_unix_timestamp_in_milli_seconds: fragment.running_at,
                    });
                }
                (QueryState::Stopped, Some(stop)) if stop >= after => {
                    terminated_queries.push(TerminatedQuery {
                        query_id,
                        started_unix_timestamp_in_milli_seconds: fragment.running_at,
                        terminated_unix_timestamp_in_milli_seconds: stop,
                        error: None,
                    });
                }
                _ => {}
            }
        }
        Ok(Response::new(WorkerStatusResponse {
            after_unix_timestamp_in_milli_seconds: after,
            until_unix_timestamp_in_milli_seconds: current_timestamp_ms(),
            active_queries,
            terminated_queries,
        }))
    }

    #[instrument(skip(self, _request))]
    async fn request_version(
        &self,
        _request: Request<()>,
    ) -> Result<Response<VersionResponse>, Status> {
        Ok(Response::new(VersionResponse {
            version: "simulation".to_string(),
        }))
    }

    /// The simulated worker does not stream its status yet: a subscription fails with UNIMPLEMENTED.
    /// The controller still polls with request_status, so no trial calls this.
    /// DO: stream heartbeats and full states once the controller subscribes.
    type SubscribeWorkerStatusStream =
        futures::stream::BoxStream<'static, Result<WorkerStatusUpdate, Status>>;
    /// The coordinator does not subscribe yet.
    async fn subscribe_worker_status(
        &self,
        _request: Request<SubscribeWorkerStatusRequest>,
    ) -> Result<Response<Self::SubscribeWorkerStatusStream>, Status> {
        Err(Status::unimplemented("subscribe_worker_status"))
    }
}
