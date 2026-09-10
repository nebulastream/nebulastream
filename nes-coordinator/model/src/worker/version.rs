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

//! The catalog does not store versions, so this request only selects the workers to contact,
//! and the component that holds the worker connections requests their versions.

use crate::worker::endpoint::NetworkAddr;
use crate::worker::{Column, Model};
use crate::{Execute, IntoCondition, get_all, worker};
use anyhow::{Context, Result};
use sea_orm::{ColumnTrait, Condition, ConnectionTrait};
use serde::{Deserialize, Serialize};

/// An absent address selects every worker in the catalog.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GetWorkerVersion {
    pub host_addr: Option<NetworkAddr>,
}

impl IntoCondition for GetWorkerVersion {
    fn to_condition(&self) -> Condition {
        // The condition has no state filter, so a registered worker that is not up yet gets an entry that reports it as unreachable.
        Condition::all().add_option(self.host_addr.clone().map(|v| Column::HostAddr.eq(v)))
    }
}

impl Execute for GetWorkerVersion {
    /// The workers to contact, not their versions.
    type Response = Vec<Model>;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Vec<Model>> {
        get_all::<worker::Entity>(self, conn)
            .await
            .context("failed to fetch the workers for the version request")
    }
}

/// One worker's version or the reason why it could not be reached, and the constructors set exactly one of the two.
/// An unreachable worker does not fail the request, so the reply still holds the versions of the other workers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct WorkerVersion {
    pub worker: NetworkAddr,
    pub version: Option<String>,
    pub error: Option<String>,
}

impl WorkerVersion {
    #[must_use]
    pub fn reported(worker: NetworkAddr, version: impl Into<String>) -> Self {
        Self {
            worker,
            version: Some(version.into()),
            error: None,
        }
    }

    #[must_use]
    pub fn unreachable(worker: NetworkAddr, error: impl Into<String>) -> Self {
        Self {
            worker,
            version: None,
            error: Some(error.into()),
        }
    }
}
