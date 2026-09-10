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

use super::{ActiveModel, Column, Entity, Model};
use crate::error::{ErrorCode, catalog_write};
use crate::name::{Config, Identifier, Schema};
use crate::worker::endpoint::NetworkAddr;
use crate::{ConnectorKind, Execute};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter};
use serde::Deserialize;

/// Creates a shared sink, and queries refer to it by name.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateSink {
    pub name: Identifier,
    pub host_addr: NetworkAddr,
    pub sink_type: Identifier,
    pub schema: Schema,
    #[serde(default)]
    pub config: Config,
    /// Return the existing sink with this name instead of failing, as with SQL `CREATE ... IF NOT EXISTS`.
    #[serde(default)]
    pub if_not_exists: bool,
}

impl Execute for CreateSink {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        if self.if_not_exists
            && let Some(existing) = Entity::find()
                .filter(Column::Name.eq(self.name.clone()))
                .one(conn)
                .await
                .context("failed to load sink")?
        {
            return Ok(existing);
        }
        ActiveModel {
            name: Set(Some(self.name.clone())),
            host_addr: Set(self.host_addr.clone()),
            sink_type: Set(self.sink_type.clone()),
            schema: Set(self.schema.clone().into()),
            config: Set(self.config.clone().into()),
            kind: Set(ConnectorKind::Shared),
            ..Default::default()
        }
        .insert(conn)
        .await
        // A sink refers only to its worker, so the worker is its only possible missing reference.
        .map_err(catalog_write(
            ErrorCode::SinkAlreadyExists,
            ErrorCode::UnknownWorker,
        ))
        .context("failed to create sink")
    }
}

/// Creates a sink without a name for a single query.
/// Creating the query with this sink's id makes the query its owner.
#[derive(Clone, Debug)]
pub struct CreateAnonymousSink {
    pub sink_type: Identifier,
    pub schema: Schema,
    pub config: Config,
    pub host_addr: NetworkAddr,
    pub internal: bool,
}

impl Execute for CreateAnonymousSink {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        ActiveModel {
            name: Set(None),
            host_addr: Set(self.host_addr.clone()),
            sink_type: Set(self.sink_type.clone()),
            schema: Set(self.schema.clone().into()),
            config: Set(self.config.clone().into()),
            kind: Set(if self.internal {
                ConnectorKind::Internal
            } else {
                ConnectorKind::Anonymous
            }),
            ..Default::default()
        }
        .insert(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::SinkAlreadyExists,
            ErrorCode::UnknownWorker,
        ))
        .context("failed to create anonymous sink")
    }
}
