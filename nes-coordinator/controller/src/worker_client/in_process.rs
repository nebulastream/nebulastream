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

//! Reaches a worker that runs in the coordinator's own process.

use super::{CallError, WorkerClient};
use crate::worker_client::remote::worker_rpc_service::nes::SerializableQueryPlan;
use crate::worker_client::remote::worker_rpc_service::{
    QueryTerminationType, WorkerStatusResponse,
};
use model::error::{CodedError, ErrorCode};
use model::identifier::QueryFragmentId;
use model::query::query_fragment::QueryFragmentError;
use model::worker;
use prost::Message;
use serde_json::{Map, Value};
use std::sync::Arc;
use tokio::task::JoinError;

/// The methods may block, because the client runs each call on a blocking thread, off the async runtime.
pub trait InProcessWorker: Send + Sync + 'static {
    /// `plan` is an encoded `SerializableQueryPlan` with the fragment's id as its query id.
    /// A start of an already accepted id must fail with `QueryAlreadyRegistered`, and any other error fails the fragment.
    fn start_query_fragment(&self, plan: Vec<u8>) -> Result<(), QueryFragmentError>;
    fn stop_query_fragment(&self, id: i64, hard: bool) -> Result<(), QueryFragmentError>;
    /// Returns the serialized `WorkerStatusResponse`, as the worker's gRPC service would for `after_ms`.
    fn get_worker_status(&self, after_ms: u64) -> anyhow::Result<Vec<u8>>;
}

/// The host supplies the launcher, so this crate does not depend on a concrete worker.
pub trait EmbeddedWorkerLauncher: Send + Sync + 'static {
    /// Validates the catalog options before registration, where null selects the worker defaults.
    fn validate_config(&self, config: &Value) -> anyhow::Result<()>;

    /// `config_json` is a JSON object that always sets `data_address`.
    fn launch(&self, config_json: &str) -> anyhow::Result<Arc<dyn InProcessWorker>>;

    /// The build of this launcher's workers, returned without launching one.
    fn version(&self) -> String;
}

/// Launches a new worker on every call.
pub(crate) async fn connect(
    launcher: Arc<dyn EmbeddedWorkerLauncher>,
    worker: worker::Model,
) -> anyhow::Result<Arc<dyn InProcessWorker>> {
    let config = build_config(&worker)?;
    run_blocking(move || launcher.launch(&config)).await?
}

/// The worker process option for its data-plane address, which is spelled differently from the catalog column.
const DATA_ADDRESS_OPTION: &str = "data_address";

/// The worker's config with its data address added as an option, unless the config already sets one.
/// The catalog keeps the address in a column because the coordinator routes by it and keeps it unique,
/// but a worker reads it only from its options, and without it the worker starts no data receiver.
fn build_config(worker: &worker::Model) -> anyhow::Result<String> {
    let mut options = match &worker.config {
        Value::Null => Map::new(),
        Value::Object(options) => options.clone(),
        other => anyhow::bail!(
            "the config of worker {} is not an object: {other}",
            worker.host_addr
        ),
    };
    options
        .entry(DATA_ADDRESS_OPTION)
        .or_insert_with(|| Value::String(worker.data_addr.to_string()));
    Ok(Value::Object(options).to_string())
}

impl WorkerClient for Arc<dyn InProcessWorker> {
    async fn start(&self, plan: SerializableQueryPlan) -> Result<(), CallError> {
        let worker = self.clone();
        call(move || worker.start_query_fragment(plan.encode_to_vec())).await
    }

    async fn stop(
        &self,
        id: QueryFragmentId,
        termination: QueryTerminationType,
    ) -> Result<(), CallError> {
        let worker = self.clone();
        let hard = termination == QueryTerminationType::HardStop;
        call(move || worker.stop_query_fragment(*id, hard)).await
    }

    async fn get_status(&self, after: u64) -> anyhow::Result<WorkerStatusResponse> {
        let worker = self.clone();
        let bytes = run_blocking(move || worker.get_worker_status(after)).await??;
        Ok(WorkerStatusResponse::decode(bytes.as_slice())?)
    }
}

/// A call to a worker in this process never fails transiently.
async fn call(
    f: impl FnOnce() -> Result<(), QueryFragmentError> + Send + 'static,
) -> Result<(), CallError> {
    match run_blocking(f).await {
        Ok(Err(QueryFragmentError::Internal(CodedError {
            code: ErrorCode::QueryAlreadyRegistered,
            ..
        }))) => Err(CallError::AlreadyExists),
        Ok(result) => result.map_err(CallError::Permanent),
        Err(join_err) => Err(CallError::Permanent(QueryFragmentError::Internal(
            CodedError::new(ErrorCode::UnknownException, join_err),
        ))),
    }
}

/// Runs a blocking worker call off the async runtime and raises its panic again in the caller.
#[cfg(not(madsim))]
async fn run_blocking<R: Send + 'static>(
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R, JoinError> {
    tokio::task::spawn_blocking(f)
        .await
        .map_err(|join_err| match join_err.try_into_panic() {
            Ok(panic) => std::panic::resume_unwind(panic),
            Err(join_err) => join_err,
        })
}

/// madsim has no blocking tasks and runs no in-process worker, so the call runs inline.
#[cfg(madsim)]
async fn run_blocking<R: Send + 'static>(
    f: impl FnOnce() -> R + Send + 'static,
) -> Result<R, JoinError> {
    Ok(f())
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::worker::endpoint::NetworkAddr;
    use model::worker::{DesiredWorkerState, WorkerState};

    #[test]
    fn data_address() -> anyhow::Result<()> {
        let mut worker = worker::Model {
            host_addr: NetworkAddr::new("worker", 8080)?,
            data_addr: NetworkAddr::new("worker", 9090)?,
            max_operators: None,
            config: Value::Null,
            current_state: WorkerState::Pending,
            desired_state: DesiredWorkerState::Active,
        };
        assert_eq!(build_config(&worker)?, r#"{"data_address":"worker:9090"}"#);
        worker.config = serde_json::json!({ DATA_ADDRESS_OPTION: "other:1" });
        assert_eq!(build_config(&worker)?, r#"{"data_address":"other:1"}"#);
        worker.config = serde_json::json!([1]);
        assert!(build_config(&worker).is_err());
        Ok(())
    }
}
