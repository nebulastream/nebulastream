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
use crate::error::{ErrorCode, catalog_write};
use crate::identifier::{SinkId, SourceId};
use crate::name::Identifier;
use crate::query::query_fragment::{self, CreateQueryFragment};
use crate::query::{ActiveModel, Column, Entity, QueryWithFragments};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter};
use serde::Deserialize;
use std::collections::BTreeSet;
use uuid::Uuid;

/// Registers a query with its fragments, and links it to its sources and sinks.
/// Fails with `QueryAlreadyRegistered` when a query that is not dropped holds the name.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateQuery {
    /// A query without a name gets a UUID, so that every query can be selected by name.
    #[serde(default)]
    pub name: Option<Identifier>,
    pub sql: String,
    #[serde(default)]
    pub global_plan: Vec<u8>,
    #[serde(default)]
    pub fragments: Vec<CreateQueryFragment>,
    /// The link table records which sources a query uses, not how often it reads each one, so a self-union lists its source once.
    #[serde(default)]
    pub source_ids: BTreeSet<SourceId>,
    #[serde(default)]
    pub sink_ids: BTreeSet<SinkId>,
    /// If a query already holds the name, return that query, as with SQL `CREATE ... IF NOT EXISTS`.
    #[serde(default)]
    pub if_not_exists: bool,
}

impl Execute for CreateQuery {
    type Response = QueryWithFragments;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<QueryWithFragments> {
        if self.if_not_exists
            && let Some(name) = &self.name
            && let Some((query, fragments)) = Entity::find()
                .filter(Column::Name.eq(name.clone()))
                .filter(Column::Dropped.eq(false))
                .find_with_related(query_fragment::Entity)
                .all(conn)
                .await
                .context("failed to fetch the query that holds the name")?
                .into_iter()
                .next()
        {
            return Ok(QueryWithFragments { query, fragments });
        }
        ActiveModel {
            name: Set(self.name.clone().unwrap_or_else(|| {
                Identifier::parse(&Uuid::new_v4().to_string())
                    .expect("a UUID is a valid identifier")
            })),
            sql: Set(self.sql.clone()),
            global_plan: Set(self.global_plan.clone()),
            ..Default::default()
        }
        .insert(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::QueryAlreadyRegistered,
            ErrorCode::CatalogWriteRejected,
        ))
        .context("failed to insert query")?
        .set_placement(&self.fragments, &self.source_ids, &self.sink_ids, conn)
        .await
    }
}
