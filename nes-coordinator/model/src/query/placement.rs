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
use crate::identifier::{QueryId, SinkId, SourceId};
use crate::query::query_fragment::{self, CreateQueryFragment, QueryFragmentState};
use crate::query::query_state::QueryState;
use crate::query::{
    ActiveModel, Column, DesiredQueryState, Entity, QueryWithFragments, query_sink, query_source,
};
use crate::source::physical;
use crate::worker::DesiredWorkerState;
use crate::{ConnectorKind, coded_bail, sink, worker};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::entity::prelude::*;
use sea_orm::{DatabaseTransaction, QuerySelect};
use std::collections::{BTreeSet, HashMap};

/// A placement assigns the fragments of one run to workers.
/// Include all source and sink IDs for that run because a new placement replaces every link.
#[derive(Debug)]
pub struct Placement<'a> {
    fragments: &'a [CreateQueryFragment],
    source_ids: &'a BTreeSet<SourceId>,
    sink_ids: &'a BTreeSet<SinkId>,
}

impl<'a> Placement<'a> {
    /// Returns `PlacementFailure` if any of the three collections is empty.
    pub fn new(
        fragments: &'a [CreateQueryFragment],
        source_ids: &'a BTreeSet<SourceId>,
        sink_ids: &'a BTreeSet<SinkId>,
    ) -> Result<Self> {
        for (empty, component) in [
            (fragments.is_empty(), "fragments"),
            (source_ids.is_empty(), "sources"),
            (sink_ids.is_empty(), "sinks"),
        ] {
            if empty {
                coded_bail!(
                    ErrorCode::PlacementFailure,
                    "internal error: the placement contains no {component}"
                );
            }
        }
        Ok(Self {
            fragments,
            source_ids,
            sink_ids,
        })
    }
}

impl Entity {
    /// Replaces the fragments and connector links of an existing query and resets it to `Pending`.
    /// Supply fresh internal sources and sinks because the catalog deletes the old ones.
    /// The query keeps its anonymous sources and sinks because the global plan refers to them.
    ///
    /// Only an explicit restart may change the desired state from `Stopped` to `Completed`.
    /// Make that change in this transaction so a failed restart preserves the user's stop.
    ///
    /// A worker marked for removal may still write to sinks.
    /// Rule out further writes from the old fragments before starting the new ones.
    ///
    /// # Errors
    ///
    /// Roll back on error.
    /// For example, the catalog can detect a missing sink after it has deleted the old fragments.
    ///
    /// * `UnknownWorker` if a fragment targets an unregistered host.
    /// * `UnknownSourceName` if the catalog has no source with the given ID.
    /// * `UnknownSinkName` if the catalog has no sink with the given ID.
    /// * `CatalogWriteRejected` if the query is missing, its desired state differs from `Completed`,
    ///   or any old fragment has yet to terminate.
    ///   Other causes include negative operator counts, insufficient capacity,
    ///   workers marked for removal and attempts to take another query's connectors.
    /// * `CatalogUnavailable` if a catalog read fails or the connection fails during a write.
    pub async fn set_placement(
        query_id: QueryId,
        placement: Placement<'_>,
        txn: &DatabaseTransaction,
    ) -> Result<QueryWithFragments> {
        let desired = Self::find_by_id(query_id)
            .select_only()
            .column(Column::DesiredState)
            .into_tuple::<DesiredQueryState>()
            .one(txn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to read the query's desired state")?;
        if desired != Some(DesiredQueryState::Completed) {
            coded_bail!(
                ErrorCode::CatalogWriteRejected,
                "query {query_id} must have desired state Completed to receive a placement"
            );
        }
        // Check each fragment because `[Failed, Running]` already makes the query `Failed`.
        let live = query_fragment::Entity::find()
            .filter(query_fragment::Column::QueryId.eq(query_id))
            .filter(query_fragment::Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
            .count(txn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to count the query's live fragments")?;
        if live > 0 {
            coded_bail!(
                ErrorCode::CatalogWriteRejected,
                "cannot replace the placement of query {query_id} until all fragments have terminated ({live} remaining)"
            );
        }
        // Terminated fragments no longer count against capacity, so the worker checks can run before any deletes.
        placement.check_workers(txn).await?;
        let rejected = ErrorCode::CatalogWriteRejected;
        let write_error = catalog_write(rejected, rejected);
        query_fragment::Entity::delete_many()
            .filter(query_fragment::Column::QueryId.eq(query_id))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to delete the previous query fragments")?;
        query_source::Entity::delete_many()
            .filter(query_source::Column::QueryId.eq(query_id))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to unlink the query's sources")?;
        query_sink::Entity::delete_many()
            .filter(query_sink::Column::QueryId.eq(query_id))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to unlink the query's sinks")?;
        // New internal connectors have no owner yet, so only the old ones match the query ID.
        physical::Entity::delete_many()
            .filter(physical::Column::QueryId.eq(query_id))
            .filter(physical::Column::Kind.eq(ConnectorKind::Internal))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to delete the previous internal sources")?;
        sink::Entity::delete_many()
            .filter(sink::Column::QueryId.eq(query_id))
            .filter(sink::Column::Kind.eq(ConnectorKind::Internal))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to delete the previous internal sinks")?;
        // Inserting fragments does not trigger a state update or clear the previous run's error and timestamps.
        let query = ActiveModel {
            id: Set(query_id),
            state: Set(QueryState::Pending),
            start_timestamp: Set(None),
            stop_timestamp: Set(None),
            error: Set(None),
            ..Default::default()
        }
        .update(txn)
        .await
        .map_err(write_error)
        .context("failed to reset the query")?;
        placement.insert(query, txn).await
    }
}

impl Placement<'_> {
    pub(super) async fn check_workers(&self, txn: &DatabaseTransaction) -> Result<()> {
        let fragments = self.fragments;
        let workers = worker::Entity::find()
            .filter(worker::Column::HostAddr.is_in(fragments.iter().map(|f| f.host_addr.clone())))
            .all(txn)
            .await
            .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
            .context("failed to load the workers of the query fragments")?;
        let mut by_host: HashMap<_, _> = workers
            .iter()
            .map(|worker| (&worker.host_addr, (worker, 0_i64)))
            .collect();
        for fragment in fragments {
            let host = &fragment.host_addr;
            let Some((_, required)) = by_host.get_mut(host) else {
                coded_bail!(ErrorCode::UnknownWorker, "unknown worker {host}");
            };
            if fragment.num_operators < 0 {
                coded_bail!(
                    ErrorCode::CatalogWriteRejected,
                    "fragment on {host} has a negative operator count"
                );
            }
            *required += i64::from(fragment.num_operators);
        }
        for (worker, required) in by_host.into_values() {
            // The removal trigger only fails fragments that exist when removal begins.
            if worker.desired_state == DesiredWorkerState::Removed {
                coded_bail!(
                    ErrorCode::CatalogWriteRejected,
                    "cannot place a fragment on removed worker {}",
                    worker.host_addr
                );
            }
            let free = worker
                .free_capacity(txn)
                .await
                .map_err(|err| CodedError::new(ErrorCode::CatalogUnavailable, err))
                .context("failed to derive the free capacity of a worker")?;
            if let Some(free) = free
                && required > free
            {
                coded_bail!(
                    ErrorCode::CatalogWriteRejected,
                    "worker {} has room for {free} operators, but the placement needs {required}",
                    worker.host_addr
                );
            }
        }
        Ok(())
    }

    pub(super) async fn insert(
        self,
        query: super::Model,
        txn: &DatabaseTransaction,
    ) -> Result<QueryWithFragments> {
        let Placement {
            fragments,
            source_ids,
            sink_ids,
        } = self;
        let query_id = query.id;
        let rejected = ErrorCode::CatalogWriteRejected;
        let write_error = catalog_write(rejected, rejected);
        // The planner can create anonymous and internal connectors before the catalog assigns a query ID.
        physical::Entity::update_many()
            .col_expr(physical::Column::QueryId, Expr::value(query_id))
            .filter(physical::Column::Id.is_in(source_ids.iter().copied()))
            .filter(physical::Column::Kind.ne(ConnectorKind::Shared))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to bind the query's own sources")?;
        sink::Entity::update_many()
            .col_expr(sink::Column::QueryId, Expr::value(query_id))
            .filter(sink::Column::Id.is_in(sink_ids.iter().copied()))
            .filter(sink::Column::Kind.ne(ConnectorKind::Shared))
            .exec(txn)
            .await
            .map_err(&write_error)
            .context("failed to bind the query's own sinks")?;
        let fragments = query_fragment::Entity::insert_many(fragments.iter().map(|fragment| {
            query_fragment::ActiveModel {
                query_id: Set(query_id),
                host_addr: Set(fragment.host_addr.clone()),
                plan: Set(fragment.plan.clone()),
                num_operators: Set(fragment.num_operators),
                ..Default::default()
            }
        }))
        .exec_with_returning_many(txn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownWorker))
        .context("failed to insert query fragments")?;
        query_source::Entity::insert_many(source_ids.iter().map(|&id| query_source::ActiveModel {
            query_id: Set(query_id),
            source_id: Set(id),
        }))
        .exec(txn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownSourceName))
        .context("failed to link query sources")?;
        query_sink::Entity::insert_many(sink_ids.iter().map(|&id| query_sink::ActiveModel {
            query_id: Set(query_id),
            sink_id: Set(id),
        }))
        .exec(txn)
        .await
        .map_err(catalog_write(rejected, ErrorCode::UnknownSinkName))
        .context("failed to link query sinks")?;
        Ok(QueryWithFragments::new(query, fragments))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::code_of;

    #[test]
    fn placement_requires_fragments_sources_and_sinks() {
        let fragments = [CreateQueryFragment {
            host_addr: "worker:8080".parse().unwrap(),
            plan: vec![],
            num_operators: 1,
        }];
        let sources = BTreeSet::from([SourceId::new(1)]);
        let sinks = BTreeSet::from([SinkId::new(1)]);

        assert!(Placement::new(&fragments, &sources, &sinks).is_ok());
        for incomplete in [
            Placement::new(&[], &sources, &sinks),
            Placement::new(&fragments, &BTreeSet::new(), &sinks),
            Placement::new(&fragments, &sources, &BTreeSet::new()),
        ] {
            assert_eq!(code_of(incomplete), Some(ErrorCode::PlacementFailure));
        }
    }
}
