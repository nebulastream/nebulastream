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
use crate::source::logical;
use crate::source::physical::{ActiveModel, Column, Entity, Model};
use crate::{ConnectorKind, Execute, coded_bail};
use anyhow::Result;
use sea_orm::ActiveValue::Set;
use sea_orm::{
    ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, JsonValue, PaginatorTrait,
    QueryFilter, SqlErr,
};
use serde::Deserialize;

/// Creates a shared physical source on a worker, bound to a logical source.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreatePhysicalSource {
    #[serde(alias = "logical")]
    pub logical_source: Identifier,
    pub worker: Identifier,
    #[serde(alias = "type")]
    pub source_type: Identifier,
    #[serde(default)]
    pub source_config: Config,
    #[serde(default)]
    pub parser_config: Config,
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
                .filter(Column::Worker.eq(self.worker.clone()))
                .filter(Column::SourceType.eq(self.source_type.clone()))
                .filter(Column::SourceConfig.eq(JsonValue::from(self.source_config.clone())))
                .filter(Column::ParserConfig.eq(JsonValue::from(self.parser_config.clone())))
                .one(conn)
                .await?
        {
            return Ok(existing);
        }
        let result = ActiveModel {
            logical_source: Set(Some(self.logical_source.clone())),
            worker: Set(self.worker.clone()),
            source_type: Set(self.source_type.clone()),
            source_config: Set(self.source_config.clone().into()),
            parser_config: Set(self.parser_config.clone().into()),
            kind: Set(ConnectorKind::Shared),
            ..Default::default()
        }
        .insert(conn)
        .await;
        // SQLite does not say which foreign key failed.
        // If the logical source exists, only the worker can be missing.
        if let Err(err) = &result
            && matches!(
                err.sql_err(),
                Some(SqlErr::ForeignKeyConstraintViolation(_))
            )
            && logical::Entity::find_by_id(self.logical_source.clone())
                .count(conn)
                .await?
                > 0
        {
            coded_bail!(
                ErrorCode::UnknownWorker,
                "unknown worker {}",
                self.worker.canonical()
            );
        }
        result.map_err(catalog_write(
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
    pub parser_config: Config,
    pub worker: Identifier,
    pub internal: bool,
}

impl Execute for CreateAnonymousSource {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        // An anonymous source has no logical source, so the worker is its only possible missing reference.
        ActiveModel {
            logical_source: Set(None),
            worker: Set(self.worker.clone()),
            source_type: Set(self.source_type.clone()),
            source_config: Set(self.source_config.clone().into()),
            parser_config: Set(self.parser_config.clone().into()),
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
