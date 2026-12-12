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
use crate::query::query_fragment::{self, CreateQueryFragment, QueryFragmentState};
use crate::query::query_state::QueryState;
use crate::query::{ActiveModel, Model, QueryWithFragments, query_sink, query_source};
use crate::source::physical;
use crate::{ConnectorKind, coded_bail, sink, worker};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::entity::prelude::*;
use std::collections::BTreeSet;

impl Model {
    /// Discards the query's earlier placement, so that an ended query can run again.
    /// The ids are all of the query's sources and sinks, and the query becomes the owner of the anonymous and internal ones.
    /// Fails with `CatalogWriteRejected` while a fragment of the query has not ended,
    /// or when a worker's fragments need more operators than its capacity.
    pub async fn set_placement(
        self,
        fragments: &[CreateQueryFragment],
        source_ids: &BTreeSet<SourceId>,
        sink_ids: &BTreeSet<SinkId>,
        conn: &impl ConnectionTrait,
    ) -> Result<QueryWithFragments> {
        assert!(!fragments.is_empty(), "a placement must have a fragment");
        assert!(!source_ids.is_empty(), "a placement must have a source");
        assert!(!sink_ids.is_empty(), "a placement must have a sink");
        let query_id = self.id;
        let live = query_fragment::Entity::find()
            .filter(query_fragment::Column::QueryId.eq(query_id))
            .filter(query_fragment::Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
            .count(conn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to count the query's live fragments")?;
        if live > 0 {
            coded_bail!(
                ErrorCode::CatalogWriteRejected,
                "query {query_id} still has {live} fragments that have not ended"
            );
        }
        let query = async {
            query_fragment::Entity::delete_many()
                .filter(query_fragment::Column::QueryId.eq(query_id))
                .exec(conn)
                .await?;
            query_source::Entity::delete_many()
                .filter(query_source::Column::QueryId.eq(query_id))
                .exec(conn)
                .await?;
            query_sink::Entity::delete_many()
                .filter(query_sink::Column::QueryId.eq(query_id))
                .exec(conn)
                .await?;
            // The anonymous sources and sinks stay, because the query's global plan refers to them.
            // The new internal ones have no owner yet, so the deletes do not match them.
            physical::Entity::delete_many()
                .filter(physical::Column::QueryId.eq(query_id))
                .filter(physical::Column::Kind.eq(ConnectorKind::Internal))
                .exec(conn)
                .await?;
            sink::Entity::delete_many()
                .filter(sink::Column::QueryId.eq(query_id))
                .filter(sink::Column::Kind.eq(ConnectorKind::Internal))
                .exec(conn)
                .await?;
            // The planner creates anonymous and internal sources and sinks without an owner, so they get the query's id only here.
            physical::Entity::update_many()
                .col_expr(physical::Column::QueryId, Expr::value(query_id))
                .filter(physical::Column::Id.is_in(source_ids.iter().copied()))
                .filter(physical::Column::Kind.ne(ConnectorKind::Shared))
                .exec(conn)
                .await?;
            sink::Entity::update_many()
                .col_expr(sink::Column::QueryId, Expr::value(query_id))
                .filter(sink::Column::Id.is_in(sink_ids.iter().copied()))
                .filter(sink::Column::Kind.ne(ConnectorKind::Shared))
                .exec(conn)
                .await?;
            // The triggers never clear an error or a timestamp, and derive the state only when a fragment changes.
            ActiveModel {
                state: Set(QueryState::Pending),
                start_timestamp: Set(None),
                stop_timestamp: Set(None),
                error: Set(None),
                ..self.into()
            }
            .update(conn)
            .await
        }
        .await
        .map_err(|err| CodedError::new(ErrorCode::CatalogWriteRejected, err))
        .context("failed to reset the query")?;
        let rejected = ErrorCode::CatalogWriteRejected;
        let fragments = query_fragment::Entity::insert_many(fragments.iter().map(|fragment| {
            query_fragment::ActiveModel {
                query_id: Set(query_id),
                host_addr: Set(fragment.host_addr.clone()),
                plan: Set(fragment.plan.clone()),
                num_operators: Set(fragment.num_operators),
                ..Default::default()
            }
        }))
        .exec_with_returning_many(conn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownWorker))
        .context("failed to insert query fragments")?;
        check_capacity(&fragments, conn).await?;
        query_source::Entity::insert_many(source_ids.iter().map(|&id| query_source::ActiveModel {
            query_id: Set(query_id),
            source_id: Set(id),
        }))
        .exec(conn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownSourceName))
        .context("failed to link query sources")?;
        query_sink::Entity::insert_many(sink_ids.iter().map(|&id| query_sink::ActiveModel {
            query_id: Set(query_id),
            sink_id: Set(id),
        }))
        .exec(conn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownSinkName))
        .context("failed to link query sinks")?;
        Ok(QueryWithFragments { query, fragments })
    }
}

/// Runs after the insert of the fragments, so the free capacity already counts them.
async fn check_capacity(
    fragments: &[query_fragment::Model],
    conn: &impl ConnectionTrait,
) -> Result<()> {
    let workers = worker::Entity::find()
        .filter(worker::Column::HostAddr.is_in(fragments.iter().map(|f| f.host_addr.clone())))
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
