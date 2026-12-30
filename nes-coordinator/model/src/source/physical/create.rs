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

use crate::error::{ErrorCode, catalog_write};
use crate::name::{Config, Identifier};
use crate::source::physical::{ActiveModel, Column, Entity, Model};
use crate::worker::endpoint::NetworkAddr;
use crate::{ConnectorKind, Execute};
use anyhow::Result;
use sea_orm::ActiveValue::Set;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, JsonValue, QueryFilter,
};
use serde::Deserialize;

/// Creates a shared physical source on a worker, bound to a logical source.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreatePhysicalSource {
    #[serde(alias = "logical")]
    pub logical_source: Identifier,
    #[serde(alias = "host")]
    pub host_addr: NetworkAddr,
    #[serde(alias = "type")]
    pub source_type: Identifier,
    #[serde(default)]
    pub source_config: Config,
    #[serde(default)]
    pub input_formatter_config: Config,
    /// Return the existing source with the same full definition instead of failing, as with SQL `CREATE ... IF NOT EXISTS`.
    #[serde(default)]
    pub if_not_exists: bool,
}

impl Execute for CreatePhysicalSource {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        // Two sources that differ only in their configs are distinct, for example two FILE sources that read different paths.
        if self.if_not_exists
            && let Some(existing) = Entity::find()
                .filter(Column::LogicalSource.eq(self.logical_source.clone()))
                .filter(Column::HostAddr.eq(self.host_addr.to_string()))
                .filter(Column::SourceType.eq(self.source_type.clone()))
                .filter(Column::SourceConfig.eq(JsonValue::from(self.source_config.clone())))
                .filter(
                    Column::InputFormatterConfig
                        .eq(JsonValue::from(self.input_formatter_config.clone())),
                )
                .one(conn)
                .await?
        {
            return Ok(existing);
        }
        // A wrong logical source name is the usual cause of a missing reference, so a missing worker also gives `UnknownSourceName`.
        ActiveModel {
            logical_source: Set(Some(self.logical_source.clone())),
            host_addr: Set(self.host_addr.clone()),
            source_type: Set(self.source_type.clone()),
            source_config: Set(self.source_config.clone().into()),
            input_formatter_config: Set(self.input_formatter_config.clone().into()),
            kind: Set(ConnectorKind::Shared),
            ..Default::default()
        }
        .insert(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::SourceAlreadyExists,
            ErrorCode::UnknownSourceName,
        ))
    }
}

/// Creates a source without a logical source for a single query.
/// Creating the query with this source's id makes the query its owner.
#[derive(Clone, Debug)]
pub struct CreateAnonymousSource {
    pub source_type: Identifier,
    pub source_config: Config,
    pub input_formatter_config: Config,
    pub host_addr: NetworkAddr,
    pub internal: bool,
}

impl Execute for CreateAnonymousSource {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        // An anonymous source has no logical source, so the worker is its only possible missing reference.
        ActiveModel {
            logical_source: Set(None),
            host_addr: Set(self.host_addr.clone()),
            source_type: Set(self.source_type.clone()),
            source_config: Set(self.source_config.clone().into()),
            input_formatter_config: Set(self.input_formatter_config.clone().into()),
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
            ErrorCode::SourceAlreadyExists,
            ErrorCode::UnknownWorker,
        ))
    }
}
