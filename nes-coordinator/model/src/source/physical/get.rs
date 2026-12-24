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

use crate::identifier::SourceId;
use crate::name::{Identifier, WorkerName};
use crate::source::physical::{Column, Entity, Model};
use crate::{ConnectorKind, Execute, IntoCondition, get_all};
use anyhow::{Context, Result};
use sea_orm::{ColumnTrait, Condition, ConnectionTrait};
use serde::Deserialize;

/// Reads the physical sources that match every set field.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GetPhysicalSource {
    pub id: Option<SourceId>,
    pub worker: Option<WorkerName>,
    pub logical_source: Option<Identifier>,
    pub kind: Option<ConnectorKind>,
}

impl GetPhysicalSource {
    pub fn all() -> Self {
        Self::default()
    }

    pub fn with_id(mut self, id: SourceId) -> Self {
        self.id = Some(id);
        self
    }

    pub fn on_worker(mut self, worker: WorkerName) -> Self {
        self.worker = Some(worker);
        self
    }

    pub fn with_logical_source(mut self, logical_source: Identifier) -> Self {
        self.logical_source = Some(logical_source);
        self
    }

    pub fn with_kind(mut self, kind: ConnectorKind) -> Self {
        self.kind = Some(kind);
        self
    }
}

impl IntoCondition for GetPhysicalSource {
    fn to_condition(&self) -> Condition {
        Condition::all()
            .add_option(self.id.map(|v| Column::Id.eq(v)))
            .add_option(self.worker.clone().map(|v| Column::Worker.eq(v)))
            .add_option(
                self.logical_source
                    .clone()
                    .map(|v| Column::LogicalSource.eq(v)),
            )
            .add_option(self.kind.map(|v| Column::Kind.eq(v)))
    }
}

impl Execute for GetPhysicalSource {
    type Response = Vec<Model>;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Vec<Model>> {
        get_all::<Entity>(self, conn)
            .await
            .context("failed to fetch physical source(s)")
    }
}
