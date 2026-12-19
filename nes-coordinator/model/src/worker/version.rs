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

use crate::name::Identifier;
use crate::worker::{Column, DesiredWorkerState, Model};
use crate::{Execute, IntoCondition, get_all, worker};
use anyhow::{Context, Result};
use sea_orm::{ColumnTrait, Condition, ConnectionTrait};
use serde::{Deserialize, Serialize};

/// An absent name selects all workers except those that have been dropped.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GetWorkerVersion {
    pub name: Option<Identifier>,
}

impl IntoCondition for GetWorkerVersion {
    fn to_condition(&self) -> Condition {
        // A dropped worker's address may now belong to another worker whose version we would report under the old name.
        // Filtering on desired state keeps pending and unreachable workers in the result.
        Condition::all()
            .add(Column::DesiredState.eq(DesiredWorkerState::Active))
            .add_option(self.name.clone().map(|v| Column::Name.eq(v)))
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
    pub worker: Identifier,
    pub version: Option<String>,
    pub error: Option<String>,
}

impl WorkerVersion {
    #[must_use]
    pub fn reported(worker: Identifier, version: impl Into<String>) -> Self {
        Self {
            worker,
            version: Some(version.into()),
            error: None,
        }
    }

    #[must_use]
    pub fn unreachable(worker: Identifier, error: impl Into<String>) -> Self {
        Self {
            worker,
            version: None,
            error: Some(error.into()),
        }
    }
}
