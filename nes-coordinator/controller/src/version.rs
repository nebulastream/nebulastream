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

use crate::config::VERSION_TIMEOUT;
use crate::worker_client::in_process::EmbeddedWorkerLauncher;
use crate::worker_client::remote::WorkerRpcServiceClient;
use futures::future::join_all;
use model::worker::{self, WorkerVersion};
use tracing::debug;

/// Returns the build of each given worker, in the given order.
///
/// Requests the workers concurrently, and reports a worker as unreachable when its request fails or times out.
/// Returns the launcher's build for every worker, without a request, if `embedded` is set.
pub async fn get_worker_versions(
    workers: Vec<worker::Model>,
    embedded: Option<&dyn EmbeddedWorkerLauncher>,
) -> Vec<WorkerVersion> {
    if let Some(launcher) = embedded {
        let version = launcher.version();
        return workers
            .into_iter()
            .map(|worker| WorkerVersion::reported(worker.name, version.clone()))
            .collect();
    }

    join_all(workers.into_iter().map(get_worker_version)).await
}

async fn get_worker_version(worker: worker::Model) -> WorkerVersion {
    let Some(addr) = worker.host_addr else {
        return WorkerVersion::unreachable(worker.name, "remote worker has no control address");
    };
    let request = async {
        let mut client = WorkerRpcServiceClient::connect(format!("http://{addr}")).await?;
        anyhow::Ok(client.request_version(()).await?.into_inner().version)
    };
    let version = tokio::time::timeout(VERSION_TIMEOUT, request)
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("timed out after {VERSION_TIMEOUT:?}")));
    match version {
        Ok(version) => WorkerVersion::reported(worker.name, version),
        Err(err) => {
            debug!(%addr, error = %format_args!("{err:#}"), "could not read the worker version");
            WorkerVersion::unreachable(worker.name, err.to_string())
        }
    }
}
