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

use controller::worker_client::in_process::{EmbeddedWorkerLauncher, InProcessWorker};
use model::query::query_fragment::QueryFragmentError;
use model::query::query_state::StopMode;
use serde_json::Value;
use std::sync::Arc;

use crate::error::coded;
use ffi::StopRequestType;

#[cxx::bridge(namespace = "NES::Bridge")]
pub(crate) mod ffi {
    /// CXX checks the values against the query engine's enum at compile time.
    #[namespace = "NES"]
    #[repr(u8)]
    enum StopRequestType {
        Graceful,
        HardStop,
    }

    unsafe extern "C++" {
        // Required for the `Result` functions below, although nothing refers to it: see the comment in the header.
        include!("BridgeError.hpp");
        include!("WorkerBridge.hpp");

        #[namespace = "NES"]
        type StopRequestType;
        type WorkerBridge;
        fn start_worker(config_json: &str) -> Result<UniquePtr<WorkerBridge>>;
        fn validate_worker_config(config_json: &str) -> Result<()>;
        fn start_query_fragment(bridge: &WorkerBridge, serialized_fragment: &[u8]) -> Result<()>;
        fn stop_query_fragment(bridge: &WorkerBridge, id: i64, mode: StopRequestType)
        -> Result<()>;
        fn get_worker_status(bridge: &WorkerBridge, after_ms: u64) -> Result<UniquePtr<CxxString>>;
        fn worker_version() -> String;
    }
}

const fn stop_request(mode: StopMode) -> StopRequestType {
    match mode {
        StopMode::Graceful => StopRequestType::Graceful,
        StopMode::Hard => StopRequestType::HardStop,
    }
}

const _: () = {
    assert!(matches!(
        stop_request(StopMode::Graceful),
        StopRequestType::Graceful
    ));
    assert!(matches!(
        stop_request(StopMode::Hard),
        StopRequestType::HardStop
    ));
};

/// Launches in-process C++ workers for the embedded deployment.
pub(crate) struct BridgeWorkerLauncher;

impl EmbeddedWorkerLauncher for BridgeWorkerLauncher {
    fn validate_config(&self, config: &Value) -> anyhow::Result<()> {
        if config.is_null() {
            return Ok(());
        }
        Ok(ffi::validate_worker_config(&config.to_string()).map_err(coded)?)
    }

    fn launch(&self, config_json: &str) -> anyhow::Result<Arc<dyn InProcessWorker>> {
        Ok(Arc::new(BridgeWorker {
            bridge: ffi::start_worker(config_json).map_err(coded)?,
        }))
    }

    fn version(&self) -> String {
        ffi::worker_version()
    }
}

/// An in-process worker, backed by the C++ single-node worker through cxx.
struct BridgeWorker {
    bridge: cxx::UniquePtr<ffi::WorkerBridge>,
}

// SAFETY: The C++ worker takes calls from several threads concurrently, as it does from its gRPC service.
unsafe impl Send for BridgeWorker {}
unsafe impl Sync for BridgeWorker {}

impl InProcessWorker for BridgeWorker {
    fn start_query_fragment(&self, plan: Vec<u8>) -> Result<(), QueryFragmentError> {
        ffi::start_query_fragment(&self.bridge, &plan)
            .map_err(|thrown| QueryFragmentError::Internal(coded(thrown)))
    }

    fn stop_query_fragment(&self, id: i64, mode: StopMode) -> Result<(), QueryFragmentError> {
        ffi::stop_query_fragment(&self.bridge, id, stop_request(mode))
            .map_err(|thrown| QueryFragmentError::Internal(coded(thrown)))
    }

    fn get_worker_status(&self, after_ms: u64) -> anyhow::Result<Vec<u8>> {
        Ok(ffi::get_worker_status(&self.bridge, after_ms)
            .map_err(coded)?
            .as_bytes()
            .to_vec())
    }
}
