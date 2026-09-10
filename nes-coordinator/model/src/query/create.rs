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

use crate::error::{CodedError, ErrorCode, catalog_write};
use crate::identifier::{SinkId, SourceId};
use crate::name::Identifier;
use crate::query::query_fragment::{self, CreateQueryFragment};
use crate::query::{ActiveModel, Column, Entity, QueryWithFragments, query_sink, query_source};
use crate::source::physical;
use crate::{ConnectorKind, Execute, coded_bail, sink, worker};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::sea_query::Expr;
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter};
use serde::Deserialize;
use std::collections::{BTreeSet, HashSet};
use uuid::Uuid;

/// Registers a query with its fragments, and links it to its sources and sinks.
/// Fails with `QueryInvalid` when the query has no fragment, no source or no sink,
/// and with `CatalogWriteRejected` when a worker's non-terminal fragments need more operators than its capacity.
/// Fails with `QueryAlreadyRegistered` when a query that is not dropped holds the name.
/// The query becomes the owner of the anonymous and internal sources and sinks among the ids.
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
        if self.fragments.is_empty() {
            coded_bail!(
                ErrorCode::QueryInvalid,
                "a query must have at least one query_fragment"
            );
        }
        if self.source_ids.is_empty() {
            coded_bail!(
                ErrorCode::QueryInvalid,
                "a query must reference at least one source"
            );
        }
        if self.sink_ids.is_empty() {
            coded_bail!(
                ErrorCode::QueryInvalid,
                "a query must reference at least one sink"
            );
        }
        let query = ActiveModel {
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
        .context("failed to insert query")?;
        query_fragment::Entity::insert_many(self.fragments.iter().map(|fragment| {
            query_fragment::ActiveModel {
                query_id: Set(query.id),
                host_addr: Set(fragment.host_addr.clone()),
                plan: Set(fragment.plan.clone()),
                num_operators: Set(fragment.num_operators),
                ..Default::default()
            }
        }))
        .exec(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::CatalogWriteRejected,
            ErrorCode::UnknownWorker,
        ))
        .context("failed to insert query fragments")?;
        check_capacity(&self.fragments, conn).await?;
        query_source::Entity::insert_many(self.source_ids.iter().map(|&sid| {
            query_source::ActiveModel {
                query_id: Set(query.id),
                source_id: Set(sid),
            }
        }))
        .exec(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::CatalogWriteRejected,
            ErrorCode::UnknownSourceName,
        ))
        .context("failed to link query sources")?;
        query_sink::Entity::insert_many(self.sink_ids.iter().map(|&sid| query_sink::ActiveModel {
            query_id: Set(query.id),
            sink_id: Set(sid),
        }))
        .exec(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::CatalogWriteRejected,
            ErrorCode::UnknownSinkName,
        ))
        .context("failed to link query sinks")?;
        // The planner creates the query's anonymous and internal sources and sinks before the query row, so they get its id only here.
        physical::Entity::update_many()
            .col_expr(physical::Column::QueryId, Expr::value(query.id))
            .filter(physical::Column::Id.is_in(self.source_ids.iter().copied()))
            .filter(physical::Column::Kind.ne(ConnectorKind::Shared))
            .exec(conn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogWriteRejected, err))
            .context("failed to bind the query's own sources")?;
        sink::Entity::update_many()
            .col_expr(sink::Column::QueryId, Expr::value(query.id))
            .filter(sink::Column::Id.is_in(self.sink_ids.iter().copied()))
            .filter(sink::Column::Kind.ne(ConnectorKind::Shared))
            .exec(conn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogWriteRejected, err))
            .context("failed to bind the query's own sinks")?;
        let fragments = query_fragment::Entity::find()
            .filter(query_fragment::Column::QueryId.eq(query.id))
            .all(conn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to load created query fragments")?;
        Ok(QueryWithFragments { query, fragments })
    }
}

/// Runs after the insert of the fragments, so the free capacity already counts them.
async fn check_capacity(
    fragments: &[CreateQueryFragment],
    conn: &impl ConnectionTrait,
) -> Result<()> {
    let hosts: HashSet<_> = fragments.iter().map(|f| f.host_addr.clone()).collect();
    let workers = worker::Entity::find()
        .filter(worker::Column::HostAddr.is_in(hosts))
        .all(conn)
        .await
        .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
        .context("failed to load the workers of the query fragments")?;
    for worker in workers {
        let free = worker
            .free_capacity(conn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to derive the free capacity of a worker")?;
        if let (Some(free), Some(capacity)) = (free, worker.max_operators)
            && free < 0
        {
            coded_bail!(
                ErrorCode::CatalogWriteRejected,
                "worker {} has capacity for {capacity} operators, but its fragments need {}",
                worker.host_addr,
                i64::from(capacity) - free
            );
        }
    }
    Ok(())
}
