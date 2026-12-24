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

use crate::Execute;
use crate::name::WorkerName;
use crate::worker::{DesiredWorkerState, GetWorker};
use anyhow::Result;
use sea_orm::ConnectionTrait;
use serde::{Deserialize, Serialize};

/// An absent name selects all workers except those that have been dropped.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GetWorkerVersion {
    pub name: Option<WorkerName>,
}

impl Execute for GetWorkerVersion {
    type Response = Vec<WorkerVersion>;

    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Self::Response> {
        // Pending and unreachable workers retain their last reported build.
        let workers = GetWorker {
            name: self.name.clone(),
            desired_state: Some(DesiredWorkerState::Active),
            ..Default::default()
        }
        .execute(conn)
        .await?;
        Ok(workers
            .into_iter()
            .map(|worker| WorkerVersion {
                worker: worker.name,
                version: worker.version.unwrap_or_else(|| "unknown".into()),
            })
            .collect())
    }
}

/// The last build reported at registration, or `unknown` until the first report.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WorkerVersion {
    pub worker: WorkerName,
    pub version: String,
}
