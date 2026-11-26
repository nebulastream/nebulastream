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

//! A query source is a member of a logical source that a query defines.
//! The catalog stores its statement, and the planner binds it again for every query that reads the logical source.
//! Dropping the logical source drops its query sources.

use crate::Execute;
use crate::error::{ErrorCode, catalog_write};
use crate::name::Identifier;
use anyhow::{Context, Result};
use sea_orm::ActiveValue::{NotSet, Set};
use sea_orm::entity::prelude::*;
use sea_orm::{ConnectionTrait, QueryOrder};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "logical_source_query")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: i64,
    pub logical_source: Identifier,
    pub sql: String,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

/// Creating the same statement twice returns the existing row, so a frontend can send its setup again.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateQuerySource {
    pub logical_source: Identifier,
    pub sql: String,
}

impl Execute for CreateQuerySource {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        if let Some(existing) = Entity::find()
            .filter(Column::LogicalSource.eq(self.logical_source.clone()))
            .filter(Column::Sql.eq(self.sql.clone()))
            .one(conn)
            .await
            .context("failed to fetch existing query source")?
        {
            return Ok(existing);
        }
        ActiveModel {
            id: NotSet,
            logical_source: Set(self.logical_source.clone()),
            sql: Set(self.sql.clone()),
        }
        .insert(conn)
        .await
        // The only foreign key is the logical source.
        .map_err(catalog_write(
            ErrorCode::CatalogWriteRejected,
            ErrorCode::UnknownSourceName,
        ))
        .context("failed to insert query source")
    }
}

/// The statements of the query sources of a logical source, in the order of their creation.
pub async fn get_statements(
    logical_source: &Identifier,
    conn: &impl ConnectionTrait,
) -> Result<Vec<String>, DbErr> {
    Ok(Entity::find()
        .filter(Column::LogicalSource.eq(logical_source.clone()))
        .order_by_asc(Column::Id)
        .all(conn)
        .await?
        .into_iter()
        .map(|row| row.sql)
        .collect())
}
