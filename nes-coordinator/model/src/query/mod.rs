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

mod create;
mod drop;
mod get;
mod placement;
pub mod query_fragment;
pub(crate) mod query_sink;
pub(crate) mod query_source;
pub mod query_state;
mod stop;

pub use create::CreateQuery;
pub use drop::DropQuery;
pub use get::GetQuery;
pub use placement::Placement;
pub use query_state::DesiredQueryState;
pub use stop::StopQuery;

use crate::IntoCondition;
use crate::identifier::QueryId;
use crate::name::Identifier;
use crate::worker::{self, WorkerState};
#[cfg(test)]
use crate::{
    Execute,
    database::Database,
    worker::{GetWorker, endpoint::NetworkAddr},
};
use query_fragment::QueryFragmentState;
use query_state::{QueryState, StopMode};
use sea_orm::QueryTrait;
use sea_orm::entity::prelude::*;
use serde::Serialize;
#[cfg(test)]
use std::collections::HashMap;

/// A submitted query, which owns its fragments and its anonymous and internal sources and sinks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "query")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub id: QueryId,
    pub name: Identifier,
    pub sql: String,
    /// The optimized plan before placement, as protobuf bytes.
    /// A query that loses a worker can be placed again from it without planning its SQL again.
    #[sea_orm(column_type = "VarBinary(StringLen::None)")]
    #[serde(skip)]
    pub global_plan: Vec<u8>,
    pub state: QueryState,
    pub desired_state: DesiredQueryState,
    pub stop_mode: Option<StopMode>,
    pub start_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub stop_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    #[sea_orm(column_type = "JsonBinary")]
    pub error: Option<query_fragment::QueryError>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(has_many = "query_fragment::Entity")]
    QueryFragment,
}

impl Related<query_fragment::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::QueryFragment.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}

impl Entity {
    /// A dropped query can still appear in a lookup by name while its fragments stop.
    /// For example, if queries 7 and 8 both have the name `DEMO` and 7 was dropped, only 8 holds the name.
    pub fn find_name_holder(name: Identifier) -> sea_orm::Select<Self> {
        Self::find()
            .filter(Column::Name.eq(name))
            .filter(Column::DesiredState.ne(DesiredQueryState::Dropped))
    }
}

async fn stop_or_drop(
    filters: &GetQuery,
    desired: DesiredQueryState,
    conn: &impl ConnectionTrait,
) -> anyhow::Result<Vec<Model>> {
    // STOP must return matching dropped queries even though the catalog forbids changing their desired state.
    let target = Expr::case(
        Column::DesiredState.eq(DesiredQueryState::Dropped),
        Expr::value(DesiredQueryState::Dropped),
    )
    .finally(Expr::value(desired));
    // SQLite returns the row before AFTER triggers run, so choose the mode in the same update.
    let lost_worker = Expr::exists(
        query_fragment::Entity::find()
            .inner_join(worker::Entity)
            .filter(
                Expr::col((query_fragment::Entity, query_fragment::Column::QueryId))
                    .equals((Entity, Column::Id)),
            )
            .filter(query_fragment::Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
            .filter(
                worker::Column::CurrentState
                    .is_in([WorkerState::Unreachable, WorkerState::Removed]),
            )
            .into_query(),
    );
    let mode = Expr::case(
        Column::StopMode.eq(StopMode::Hard).or(lost_worker),
        Expr::value(StopMode::Hard),
    )
    .finally(Expr::value(StopMode::Graceful));
    let mut queries = Entity::update_many()
        .col_expr(Column::DesiredState, target.into())
        .col_expr(Column::StopMode, mode.into())
        .filter(filters.to_condition())
        .exec_with_returning(conn)
        .await?;
    queries.sort_unstable_by_key(|query| query.id);
    Ok(queries)
}

/// When requested, fragments appear in ascending ID order.
/// Their positions can differ from those in the placement request.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueryWithFragments {
    pub query: Model,
    pub fragments: Vec<query_fragment::Model>,
}

impl QueryWithFragments {
    fn new(query: Model, mut fragments: Vec<query_fragment::Model>) -> Self {
        fragments.sort_unstable_by_key(|fragment| fragment.id);
        Self { query, fragments }
    }
}

#[cfg(any(test, feature = "testing"))]
mod arbitrary;
#[cfg(any(test, feature = "testing"))]
pub use arbitrary::{CreateQueryWithRefs, setup_refs};

#[cfg(test)]
pub(crate) async fn setup(
    db: &Database,
    req: &mut CreateQueryWithRefs,
) -> (Model, Vec<query_fragment::Model>) {
    let txn = db.begin().await.unwrap();
    setup_refs(&txn, req).await;
    let created = req.query.execute(&txn).await.unwrap();
    txn.commit().await.unwrap();
    (created.query, created.fragments)
}

#[cfg(test)]
pub(crate) async fn free_capacities(db: &Database) -> HashMap<NetworkAddr, Option<i64>> {
    let mut free = HashMap::new();
    for worker in GetWorker::all().execute(db).await.unwrap() {
        let capacity = worker.free_capacity(db).await.unwrap();
        free.insert(worker.host_addr, capacity);
    }
    free
}

#[cfg(test)]
pub(crate) async fn walk_one(
    fragment: &query_fragment::Model,
    target: query_fragment::QueryFragmentState,
    db: &Database,
) -> query_fragment::Model {
    use query_fragment::QueryFragmentState::*;
    let path = match target {
        Pending => vec![],
        Started => vec![Started],
        Running => vec![Started, Running],
        Completed => vec![Started, Running, Completed],
        Stopped => vec![Stopped],
        Failed => vec![Failed],
    };
    let mut current = fragment.clone();
    for state in path {
        if current.current_state >= state {
            continue;
        }
        current.with_state(state).update(db).await.unwrap();
        current = query_fragment::Entity::find_by_id(current.id)
            .one(db)
            .await
            .unwrap()
            .unwrap();
    }
    current
}

#[cfg(test)]
pub(crate) async fn walk_all(
    fragments: &[query_fragment::Model],
    target: QueryFragmentState,
    db: &Database,
) -> (Model, Vec<query_fragment::Model>) {
    let mut updated = Vec::with_capacity(fragments.len());
    for f in fragments {
        updated.push(walk_one(f, target, db).await);
    }
    let query = Entity::find_by_id(fragments[0].query_id)
        .one(db)
        .await
        .unwrap()
        .expect("query not found");
    (query, updated)
}

#[cfg(test)]
mod tests {
    use crate::database::Database;
    use crate::error::{CodedError, ErrorCode, code_of};
    use crate::name::Identifier;
    use crate::query::arbitrary::{create_connectors, two_worker_query};
    use crate::query::query_fragment::{
        self, CreateQueryFragment, DesiredQueryFragmentState, QueryError, QueryFragmentError,
        QueryFragmentState, QueryFragmentTransition,
    };
    use crate::query::query_state::{QueryState, StopMode};
    use crate::query::{
        self, CreateQuery, CreateQueryWithRefs, DesiredQueryState, DropQuery, GetQuery, Placement,
        StopQuery, free_capacities, query_sink, query_source, setup, setup_refs, walk_all,
        walk_one,
    };
    use crate::sink::{self, DropSink, GetSink};
    use crate::source::physical::{self, DropPhysicalSource, GetPhysicalSource};
    use crate::statement::ParsedStatement;
    use crate::worker::{self, DropWorker, WorkerTransition};
    use crate::{ConnectorKind, Execute};
    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::any;
    use proptest::sample::{Index, select, subsequence};
    use sea_orm::{
        ActiveModelTrait, ActiveValue::Set, ConnectionTrait, EntityTrait, Iterable, PaginatorTrait,
    };
    use test_strategy::proptest;
    use uuid::Uuid;

    #[proptest]
    fn query_orders_fragments_by_id(mut row: query::QueryWithFragments) {
        row.fragments.reverse();
        let ordered = query::QueryWithFragments::new(row.query, row.fragments);
        assert!(ordered.fragments.is_sorted_by_key(|fragment| fragment.id));
    }

    #[proptest(async = "tokio")]
    async fn create_and_get(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        match &req.query.name {
            Some(name) => assert_eq!(&created.name, name),
            None => assert!(Uuid::parse_str(created.name.canonical()).is_ok()),
        }
        assert_eq!(created.sql, req.query.sql);
        assert_eq!(created.global_plan, req.query.global_plan);
        assert_eq!(created.state, QueryState::Pending);
        assert_eq!(created.desired_state, DesiredQueryState::Completed);
        assert_eq!(created.stop_mode, None);
        let json = serde_json::to_value(&created).unwrap();
        assert_eq!(json["desired_state"], "Completed");
        assert!(json.get("dropped").is_none());
        assert!(created.error.is_none());
        assert!(created.start_timestamp.is_none());
        assert!(created.stop_timestamp.is_none());
        assert!(fragments.is_sorted_by_key(|fragment| fragment.id));
        assert!(req.query.fragments.iter().all(|requested| {
            fragments.iter().any(|f| {
                f.host_addr == requested.host_addr
                    && f.plan == requested.plan
                    && f.num_operators == requested.num_operators
            })
        }));
        assert!(fragments.iter().all(|f| {
            f.query_id == created.id
                && f.current_state == QueryFragmentState::Pending
                && f.start_timestamp.is_none()
                && f.stop_timestamp.is_none()
                && f.error.is_none()
        }));
    }

    #[tokio::test]
    async fn stop_mode_can_only_escalate_within_a_placement() {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut two_worker_query()).await;
        let invalid = db
            .execute_unprepared("UPDATE query SET stop_mode = 'Invalid'")
            .await
            .unwrap_err();
        assert!(
            invalid.to_string().contains("CHECK constraint failed"),
            "{invalid}"
        );
        assert_eq!(
            GetQuery::all().execute(&db).await.unwrap()[0].query,
            created
        );

        let graceful = Some(StopMode::Graceful);
        let hard = Some(StopMode::Hard);
        for state in [QueryFragmentState::Pending, QueryFragmentState::Stopped] {
            let (query, _) = walk_all(&fragments, state, &db).await;
            for (from, to, allowed) in [
                (None, None, true),
                (None, graceful, true),
                (None, hard, true),
                (graceful, None, false),
                (graceful, graceful, true),
                (graceful, hard, true),
                (hard, None, false),
                (hard, graceful, false),
                (hard, hard, true),
            ] {
                let txn = db.begin().await.unwrap();
                let mut update: query::ActiveModel = query.clone().into();
                update.stop_mode = Set(from);
                let mut expected = update.clone().update(&txn).await.unwrap();
                update.stop_mode = Set(to);
                let result = update.update(&txn).await;
                if allowed {
                    result.unwrap();
                    expected.stop_mode = to;
                } else {
                    let err = result.unwrap_err();
                    assert!(err.to_string().contains("Cannot weaken a stop"), "{err}");
                }
                assert_eq!(
                    GetQuery::all().execute(&txn).await.unwrap()[0].query,
                    expected
                );
                txn.rollback().await.unwrap();
            }
        }
    }

    #[proptest(async = "tokio")]
    async fn drop_deletes_after_termination(
        mut req: CreateQueryWithRefs,
        fail_first: bool,
        #[strategy(select(vec![QueryFragmentState::Stopped, QueryFragmentState::Failed]))]
        terminal: QueryFragmentState,
    ) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        let by_id = GetQuery::all().with_id(created.id);
        let (last, mut others) = fragments.split_last().unwrap();
        if fail_first && let Some((first, rest)) = others.split_first() {
            walk_one(first, QueryFragmentState::Failed, &db).await;
            others = rest;
        }

        let dropped = DropQuery::all()
            .with_filters(by_id.clone())
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(dropped[0].desired_state, DesiredQueryState::Dropped);
        assert_eq!(DropQuery::all().execute(&db).await.unwrap(), dropped);
        assert_eq!(StopQuery::all().execute(&db).await.unwrap(), dropped);
        let restart = query::ActiveModel {
            id: Set(created.id),
            desired_state: Set(DesiredQueryState::Completed),
            ..Default::default()
        };
        assert!(restart.update(&db).await.is_err());

        for fragment in others {
            walk_one(fragment, terminal, &db).await;
            let rows = by_id.clone().with_fragments().execute(&db).await.unwrap();
            let [row] = rows.as_slice() else {
                panic!("a dropped query with a running fragment must stay");
            };
            assert_eq!(row.query.desired_state, DesiredQueryState::Dropped);
            let mode = if fail_first || terminal == QueryFragmentState::Failed {
                StopMode::Hard
            } else {
                StopMode::Graceful
            };
            assert_eq!(row.query.stop_mode, Some(mode));
            assert!(
                row.fragments
                    .iter()
                    .all(|f| f.desired_state == DesiredQueryFragmentState::Stopped)
            );
        }
        // The write still returns its row, although the trigger deletes the query and the fragment with it.
        last.with_state(terminal).update(&db).await.unwrap();
        assert!(by_id.execute(&db).await.unwrap().is_empty());
        assert_eq!(query_fragment::Entity::find().count(&db).await.unwrap(), 0);
    }

    #[proptest(async = "tokio")]
    async fn drop_deletes_terminated_query(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        let (mut completed, _) = walk_all(&fragments, QueryFragmentState::Completed, &db).await;
        let by_id = GetQuery::all().with_id(created.id);

        let dropped = DropQuery::all()
            .with_filters(by_id.clone())
            .execute(&db)
            .await
            .unwrap();
        completed.desired_state = DesiredQueryState::Dropped;
        completed.stop_mode = Some(StopMode::Graceful);
        assert_eq!(dropped, [completed]);
        assert!(by_id.execute(&db).await.unwrap().is_empty());

        let placement = req.query.placement().unwrap();
        let txn = db.begin().await.unwrap();
        let result = query::Entity::set_placement(created.id, placement, &txn).await;
        assert_eq!(code_of(result), Some(ErrorCode::CatalogWriteRejected));
        txn.rollback().await.unwrap();
    }

    #[proptest(async = "tokio")]
    async fn timestamp_derivation(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;
        let (query, fragments) = walk_all(&fragments, QueryFragmentState::Running, &db).await;
        assert_eq!(query.state, QueryState::Running);
        assert!(query.start_timestamp.is_some());
        assert!(query.stop_timestamp.is_none());
        let (query, _) = walk_all(&fragments, QueryFragmentState::Completed, &db).await;
        assert_eq!(query.state, QueryState::Completed);
        assert!(query.start_timestamp.is_some());
        assert!(query.stop_timestamp.is_some());
    }

    #[proptest(async = "tokio")]
    async fn hard_delete_cascades_full_chain(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        setup_refs(&db, &mut req).await;
        let before = free_capacities(&db).await;
        let txn = db.begin().await.unwrap();
        let created = req.query.execute(&txn).await.unwrap().query;
        txn.commit().await.unwrap();
        let shared = req.kind == ConnectorKind::Shared;

        query::Entity::delete_by_id(created.id)
            .exec(&db)
            .await
            .unwrap();

        assert_eq!(free_capacities(&db).await, before);
        assert_eq!(query_fragment::Entity::find().count(&db).await.unwrap(), 0);
        assert_eq!(query_source::Entity::find().count(&db).await.unwrap(), 0);
        assert_eq!(query_sink::Entity::find().count(&db).await.unwrap(), 0);

        for &id in &req.query.source_ids {
            let found = physical::Entity::find_by_id(id).one(&db).await.unwrap();
            assert_eq!(found.is_some(), shared);
        }
        for &id in &req.query.sink_ids {
            let found = sink::Entity::find_by_id(id).one(&db).await.unwrap();
            assert_eq!(found.is_some(), shared);
        }
    }

    #[tokio::test]
    async fn query_error_keeps_first_reported_failure() {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut two_worker_query()).await;
        let first =
            QueryFragmentError::Internal(CodedError::new(ErrorCode::PlacementFailure, "first"));
        let second = QueryFragmentError::Transport {
            msg: "second".into(),
        };

        // The second report has an earlier timestamp because worker clocks can disagree.
        for (fragment, error, time) in [
            (&fragments[0], first.clone(), 2),
            (&fragments[1], second, 1),
        ] {
            let mut update: query_fragment::ActiveModel = fragment.clone().into();
            update.apply_transition(QueryFragmentTransition::Failed {
                start_timestamp: None,
                stop_timestamp: chrono::DateTime::from_timestamp(time, 0).unwrap(),
                error,
            });
            update.update(&db).await.unwrap();
        }

        let query = &GetQuery::all().execute(&db).await.unwrap()[0].query;
        assert_eq!(query.state, QueryState::Failed);
        assert_eq!(query.stop_mode, Some(StopMode::Hard));
        assert_eq!(
            query.error,
            Some(QueryError {
                host_addr: fragments[0].host_addr.clone(),
                error: first,
            })
        );
    }

    #[proptest(async = "tokio")]
    async fn drop_blocked_by_active_query(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        let drop_sources = || ParsedStatement::DropPhysicalSource(DropPhysicalSource::all());
        let drop_sinks = || ParsedStatement::DropSink(DropSink::all());
        let counts = || async {
            let sources = physical::Entity::find().count(&db).await.unwrap();
            (sources, sink::Entity::find().count(&db).await.unwrap())
        };
        let before = counts().await;

        // A drop matches only shared sources and sinks, so for the other kinds it matches nothing and succeeds.
        let shared = req.kind == ConnectorKind::Shared;
        for result in [
            drop_sources().execute_with(&db).await,
            drop_sinks().execute_with(&db).await,
        ] {
            if shared {
                let err = result.unwrap_err();
                let coded = err.downcast_ref::<CodedError>().unwrap();
                assert_eq!(coded.code, ErrorCode::CatalogWriteRejected);
                let blocker = format!("query {} still", created.id);
                assert!(coded.msg.contains(&blocker), "{}", coded.msg);
            } else {
                result.unwrap();
            }
        }
        assert_eq!(counts().await, before);

        walk_all(&fragments, QueryFragmentState::Completed, &db).await;

        drop_sources().execute_with(&db).await.unwrap();
        drop_sinks().execute_with(&db).await.unwrap();
        assert_eq!(counts().await, if shared { (0, 0) } else { before });
    }

    #[proptest(async = "tokio")]
    async fn name_unique_until_dropped(mut req: CreateQueryWithRefs, name: Identifier) {
        let db = Database::for_test().await;
        // Every query below reuses the same fragments, so the workers need room for them several times.
        req.workers.iter_mut().for_each(|w| w.max_operators = None);
        req.query.name = Some(name);
        let (first, _) = setup(&db, &mut req).await;

        let txn = db.begin().await.unwrap();
        StopQuery::all().execute(&txn).await.unwrap();
        let taken = code_of(req.query.execute(&txn).await);
        txn.rollback().await.unwrap();
        assert_eq!(taken, Some(ErrorCode::QueryAlreadyRegistered));
        let retry = CreateQuery {
            if_not_exists: true,
            fragments: vec![],
            ..req.query.clone()
        };
        let txn = db.begin().await.unwrap();
        assert_eq!(retry.execute(&txn).await.unwrap().query, first);

        DropQuery::all()
            .with_filters(GetQuery::all().with_id(first.id))
            .execute(&txn)
            .await
            .unwrap();
        req.refresh_owned_connectors(&txn).await;
        let second = req.query.execute(&txn).await.unwrap();
        assert_ne!(second.query.id, first.id);
        assert_eq!(retry.execute(&txn).await.unwrap(), second);

        let mut dropped = first;
        dropped.desired_state = DesiredQueryState::Dropped;
        dropped.stop_mode = Some(StopMode::Graceful);
        let mut stopped = second.query;
        stopped.desired_state = DesiredQueryState::Stopped;
        stopped.stop_mode = Some(StopMode::Graceful);
        assert_eq!(
            StopQuery::all().execute(&txn).await.unwrap(),
            [dropped, stopped]
        );
        txn.commit().await.unwrap();
    }

    #[tokio::test]
    async fn connector_ownership_cannot_change_or_be_cleared() {
        let db = Database::for_test().await;
        let mut req = two_worker_query();
        req.kind = ConnectorKind::Anonymous;
        let (owner, _) = setup(&db, &mut req).await;

        req.query.name = Some("other_query".parse().unwrap());
        let (source_ids, sink_ids) = create_connectors(&db, &req, req.kind).await;
        let foreign_sink = CreateQuery {
            source_ids,
            ..req.query.clone()
        };
        let foreign_source = CreateQuery {
            sink_ids,
            ..req.query
        };
        for (query, kind) in [(foreign_source, "sources"), (foreign_sink, "sinks")] {
            let err = ParsedStatement::CreateQuery(query)
                .execute_with(&db)
                .await
                .unwrap_err();
            let context = format!("failed to bind the query's own {kind}");
            assert_eq!(err.to_string(), context);
            let coded = err.downcast_ref::<CodedError>().unwrap();
            assert_eq!(coded.code, ErrorCode::CatalogWriteRejected);
        }

        let id = owner.id;
        for table in ["physical_source", "sink"] {
            let clear = format!("UPDATE {table} SET query_id = NULL WHERE query_id = {id}");
            assert!(db.execute_unprepared(&clear).await.is_err());
        }
    }

    #[proptest(async = "tokio")]
    async fn queries_are_independent(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        // The second query reuses the fragments of the first, so the workers need room for them twice.
        req.workers.iter_mut().for_each(|w| w.max_operators = None);
        let (first, first_fragments) = setup(&db, &mut req).await;
        let txn = db.begin().await.unwrap();
        req.refresh_owned_connectors(&txn).await;
        req.query.name = None;
        let second = req.query.execute(&txn).await.unwrap();
        txn.commit().await.unwrap();
        let get_second = GetQuery::all().with_id(second.query.id);

        let stop_first = StopQuery::all().with_filters(GetQuery::all().with_id(first.id));
        let stopped = stop_first.execute(&db).await.unwrap();
        assert_eq!(stopped[0].desired_state, DesiredQueryState::Stopped);
        assert_eq!(stop_first.execute(&db).await.unwrap(), stopped);
        let first_rows = GetQuery::all().with_id(first.id).with_fragments();
        let first_rows = first_rows.execute(&db).await.unwrap();
        assert_eq!(first_rows[0].query, stopped[0]);
        assert!(
            first_rows[0]
                .fragments
                .iter()
                .all(|f| f.desired_state == DesiredQueryFragmentState::Stopped)
        );
        walk_one(&first_fragments[0], QueryFragmentState::Failed, &db).await;

        let found = get_second.with_fragments().execute(&db).await.unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0], second);
        let by_name = GetQuery {
            name: Some(second.query.name.clone()),
            ..GetQuery::all()
        };
        assert_eq!(by_name.execute(&db).await.unwrap()[0].query, second.query);
        let failed = GetQuery {
            state: Some(QueryState::Failed),
            ..GetQuery::all()
        };
        let failed = failed.execute(&db).await.unwrap();
        assert_eq!((failed.len(), failed[0].query.id), (1, first.id));

        query::Entity::delete_by_id(first.id)
            .exec(&db)
            .await
            .unwrap();
        let sources = physical::Entity::find().count(&db).await.unwrap();
        assert_eq!(sources, req.query.source_ids.len() as u64);
        assert_eq!(sink::Entity::find().count(&db).await.unwrap(), 1);
    }

    #[proptest(async = "tokio")]
    async fn invalid_query_rejected(mut req: CreateQueryWithRefs) {
        let db = &Database::for_test().await;
        req.workers[0].max_operators = Some(i32::MAX - 1);
        setup_refs(db, &mut req).await;
        let code = |query: CreateQuery| async move {
            code_of(ParsedStatement::CreateQuery(query).execute_with(db).await)
        };
        let valid = req.query;
        let mut oversized = valid.clone();
        oversized.fragments[0].host_addr = req.workers[0].host_addr.clone();
        oversized.fragments[0].num_operators = i32::MAX;
        assert_eq!(code(oversized).await, Some(ErrorCode::CatalogWriteRejected));
        let mut unplaced = valid.clone();
        unplaced.fragments[0].host_addr = "no-such-worker:8080".parse().unwrap();
        assert_eq!(code(unplaced).await, Some(ErrorCode::UnknownWorker));
        let mut negative = valid.clone();
        negative.fragments[0].num_operators = -1;
        assert_eq!(code(negative).await, Some(ErrorCode::CatalogWriteRejected));
        let unknown_source = CreateQuery {
            source_ids: [i64::MAX.into()].into(),
            ..valid.clone()
        };
        let unknown_sink = CreateQuery {
            sink_ids: [i64::MAX.into()].into(),
            ..valid
        };
        assert_eq!(
            code(unknown_source).await,
            Some(ErrorCode::UnknownSourceName)
        );
        assert_eq!(code(unknown_sink).await, Some(ErrorCode::UnknownSinkName));
        assert_eq!(query::Entity::find().count(db).await.unwrap(), 0);
        assert_eq!(query_fragment::Entity::find().count(db).await.unwrap(), 0);
    }

    #[proptest(async = "tokio")]
    async fn stop_survives_worker_removal(mut req: CreateQueryWithRefs, stop_first: bool) {
        let db = Database::for_test().await;
        req.kind = ConnectorKind::Shared;
        req.query.fragments.truncate(1);
        let (created, fragments) = setup(&db, &mut req).await;
        let stop = StopQuery::all();
        if stop_first {
            stop.execute(&db).await.unwrap();
        }
        let removed = DropWorker::new(fragments[0].host_addr.clone())
            .execute(&db)
            .await
            .unwrap()
            .unwrap();
        let rows = GetQuery::all().with_fragments();
        if !stop_first {
            let failed = rows.execute(&db).await.unwrap();
            assert_eq!(failed[0].query.desired_state, DesiredQueryState::Completed);
            assert_eq!(failed[0].query.stop_mode, Some(StopMode::Hard));
            stop.execute(&db).await.unwrap();
        }
        let before = rows.execute(&db).await.unwrap();
        assert_eq!(before[0].query.state, QueryState::Failed);
        assert_eq!(before[0].query.desired_state, DesiredQueryState::Stopped);
        assert_eq!(before[0].query.stop_mode, Some(StopMode::Hard));
        assert_eq!(
            before[0].fragments[0].desired_state,
            DesiredQueryFragmentState::Stopped
        );

        // Register the worker again so only the user's stop prevents placement.
        let mut removed: worker::ActiveModel = removed.into();
        removed.apply_transition(WorkerTransition::Removed);
        removed.update(&db).await.unwrap();
        let worker = req
            .workers
            .iter()
            .find(|w| w.host_addr == fragments[0].host_addr)
            .unwrap();
        worker.execute(&db).await.unwrap();

        let txn = db.begin().await.unwrap();
        let placement = req.query.placement().unwrap();
        let result = query::Entity::set_placement(created.id, placement, &txn).await;
        assert_eq!(code_of(result), Some(ErrorCode::CatalogWriteRejected));
        assert_eq!(rows.execute(&txn).await.unwrap(), before);
        txn.rollback().await.unwrap();
    }

    #[tokio::test]
    async fn restart_changes_intent_and_placement_together() {
        let rows = GetQuery::all().with_fragments();
        for (terminal, mode) in [
            (QueryFragmentState::Stopped, StopMode::Graceful),
            (QueryFragmentState::Failed, StopMode::Hard),
        ] {
            let db = Database::for_test().await;
            let mut req = two_worker_query();
            let (created, fragments) = setup(&db, &mut req).await;
            req.query.fragments.truncate(1);
            StopQuery::all().execute(&db).await.unwrap();
            walk_all(&fragments, terminal, &db).await;
            let before = rows.execute(&db).await.unwrap();
            let links = connector_links(&db).await;
            assert_eq!(before[0].query.desired_state, DesiredQueryState::Stopped);
            assert_eq!(before[0].query.stop_mode, Some(mode));
            let start = query::ActiveModel {
                id: Set(created.id),
                desired_state: Set(DesiredQueryState::Completed),
                ..Default::default()
            };
            req.query.fragments[0].plan.push(0);
            let query = &req.query;
            let txn = db.begin().await.unwrap();
            start.clone().update(&txn).await.unwrap();
            let unknown = [i64::MAX.into()].into();
            let invalid = Placement::new(&query.fragments, &query.source_ids, &unknown).unwrap();
            let failed = query::Entity::set_placement(created.id, invalid, &txn).await;
            assert_eq!(code_of(failed), Some(ErrorCode::UnknownSinkName));
            txn.rollback().await.unwrap();
            assert_eq!(rows.execute(&db).await.unwrap(), before);
            assert_eq!(connector_links(&db).await, links);

            let txn = db.begin().await.unwrap();
            start.update(&txn).await.unwrap();
            let current = rows.execute(&txn).await.unwrap();
            assert_eq!(current[0].fragments, before[0].fragments);
            assert_eq!(current[0].query.stop_mode, before[0].query.stop_mode);
            let valid = query.placement().unwrap();
            let placed = query::Entity::set_placement(created.id, valid, &txn)
                .await
                .unwrap();
            txn.commit().await.unwrap();
            assert_eq!(placed.query, created);
            assert_eq!(placed.fragments.len(), 1);
            let fragment = &placed.fragments[0];
            assert_eq!(fragment.plan, query.fragments[0].plan);
            assert_eq!(fragment.desired_state, DesiredQueryFragmentState::Completed);
        }
    }

    async fn connector_links(
        conn: &impl ConnectionTrait,
    ) -> (Vec<query_source::Model>, Vec<query_sink::Model>) {
        let mut sources = query_source::Entity::find().all(conn).await.unwrap();
        let mut sinks = query_sink::Entity::find().all(conn).await.unwrap();
        sources.sort_unstable_by_key(|link| (link.query_id, link.source_id));
        sinks.sort_unstable_by_key(|link| (link.query_id, link.sink_id));
        (sources, sinks)
    }

    #[proptest(async = "tokio")]
    async fn terminated_query_runs_again(
        mut req: CreateQueryWithRefs,
        #[strategy(select(vec![ConnectorKind::Shared, ConnectorKind::Anonymous]))]
        kind: ConnectorKind,
        #[strategy(select(QueryFragmentState::TERMINAL.to_vec()))]
        terminal_state: QueryFragmentState,
    ) {
        let db = Database::for_test().await;
        req.kind = kind;
        let (created, mut fragments) = setup(&db, &mut req).await;
        // The second replacement must delete the internal connectors from the first.
        for _ in 0..2 {
            walk_all(&fragments, terminal_state, &db).await;
            let txn = db.begin().await.unwrap();
            let (mut source_ids, mut sink_ids) =
                create_connectors(&txn, &req, ConnectorKind::Internal).await;
            source_ids.extend(&req.query.source_ids);
            sink_ids.extend(&req.query.sink_ids);
            let placement = Placement::new(&req.query.fragments, &source_ids, &sink_ids).unwrap();
            let placed = query::Entity::set_placement(created.id, placement, &txn)
                .await
                .unwrap();
            txn.commit().await.unwrap();

            assert_eq!(placed.query, created);
            assert!(placed.fragments.is_sorted_by_key(|fragment| fragment.id));
            assert!(fragments.iter().all(|old| old.id < placed.fragments[0].id));
            let rows = GetQuery::all().with_fragments();
            assert_eq!(
                rows.execute(&db).await.unwrap(),
                std::slice::from_ref(&placed)
            );
            let sources = GetPhysicalSource::all().execute(&db).await.unwrap();
            let sinks = GetSink::all().execute(&db).await.unwrap();
            assert!(sources.iter().map(|row| &row.id).eq(&source_ids));
            assert!(sinks.iter().map(|row| &row.id).eq(&sink_ids));
            let (source_links, sink_links) = connector_links(&db).await;
            assert!(source_links.iter().map(|row| row.source_id).eq(source_ids));
            assert!(sink_links.iter().map(|row| row.sink_id).eq(sink_ids));
            fragments = placed.fragments;
        }
    }

    #[tokio::test]
    async fn replacement_respects_another_running_query() {
        let db = Database::for_test().await;
        let mut req = two_worker_query();
        let (first, fragments) = setup(&db, &mut req).await;

        let txn = db.begin().await.unwrap();
        req.query.name = Some("other_query".parse().unwrap());
        let second = req.query.execute(&txn).await.unwrap();
        txn.commit().await.unwrap();
        walk_all(&second.fragments, QueryFragmentState::Running, &db).await;
        walk_all(&fragments, QueryFragmentState::Completed, &db).await;
        let other = GetQuery::all().with_id(second.query.id).with_fragments();
        let before = other.execute(&db).await.unwrap();
        let links = connector_links(&db).await;

        req.query.fragments[0].num_operators = 2;
        let txn = db.begin().await.unwrap();
        let placement = req.query.placement().unwrap();
        let result = query::Entity::set_placement(first.id, placement, &txn).await;
        assert_eq!(code_of(result), Some(ErrorCode::CatalogWriteRejected));
        txn.rollback().await.unwrap();

        req.query.fragments[0].num_operators = 1;
        let txn = db.begin().await.unwrap();
        let placement = req.query.placement().unwrap();
        query::Entity::set_placement(first.id, placement, &txn)
            .await
            .unwrap();
        txn.commit().await.unwrap();
        assert_eq!(other.execute(&db).await.unwrap(), before);
        assert_eq!(connector_links(&db).await, links);
    }

    #[proptest(async = "tokio")]
    async fn placement_checks_precede_writes(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        for worker in &mut req.workers {
            worker.max_operators = Some(i32::MAX);
        }
        let (created, fragments) = setup(&db, &mut req).await;
        let assert_rejected = async |new: &[CreateQueryFragment], expected: ErrorCode| {
            let txn = db.begin().await.unwrap();
            let snapshot = async || {
                let rows = GetQuery::all()
                    .with_fragments()
                    .execute(&txn)
                    .await
                    .unwrap();
                (rows, connector_links(&txn).await)
            };
            let before = snapshot().await;
            let placement =
                Placement::new(new, &req.query.source_ids, &req.query.sink_ids).unwrap();
            let placed = query::Entity::set_placement(created.id, placement, &txn).await;
            assert_eq!(code_of(placed), Some(expected));
            assert_eq!(snapshot().await, before);
            txn.rollback().await.unwrap();
        };

        let (live, others) = fragments.split_first().unwrap();
        for fragment in others {
            walk_one(fragment, QueryFragmentState::Failed, &db).await;
        }
        let original = &req.query.fragments;
        let rejected = ErrorCode::CatalogWriteRejected;
        assert_rejected(original, rejected).await;

        walk_one(live, QueryFragmentState::Completed, &db).await;
        let mut oversized = original[0].clone();
        oversized.num_operators = i32::MAX;
        let mut invalid = vec![oversized; 2];
        assert_rejected(&invalid, rejected).await;

        invalid.truncate(1);
        invalid[0].num_operators = -1;
        assert_rejected(&invalid, rejected).await;

        invalid[0].num_operators = 1;
        invalid[0].host_addr = "no-such-worker:8080".parse().unwrap();
        assert_rejected(&invalid, ErrorCode::UnknownWorker).await;

        let removed = DropWorker::new(live.host_addr.clone())
            .execute(&db)
            .await
            .unwrap()
            .unwrap();
        assert_rejected(original, rejected).await;
        let mut removed: worker::ActiveModel = removed.into();
        removed.apply_transition(WorkerTransition::Removed);
        removed.update(&db).await.unwrap();
        assert_rejected(original, rejected).await;
    }

    fn legal(from: QueryFragmentState, to: QueryFragmentState) -> bool {
        use QueryFragmentState::*;
        match from {
            Pending => to != Pending,
            Started => to != Started,
            Running => matches!(to, Pending | Completed | Stopped | Failed),
            Completed | Stopped | Failed => false,
        }
    }

    fn derived(states: &[QueryFragmentState], previous: QueryState) -> QueryState {
        use QueryFragmentState::*;
        let only = |allowed: &[QueryFragmentState]| states.iter().all(|s| allowed.contains(s));
        if states.contains(&Failed) {
            QueryState::Failed
        } else if states.contains(&Pending) {
            QueryState::Pending
        } else if only(&[Completed]) {
            QueryState::Completed
        } else if only(&[Completed, Stopped]) {
            QueryState::Stopped
        } else if only(&[Running, Completed]) {
            QueryState::Running
        } else if only(&[Started, Running, Completed]) {
            QueryState::Started
        } else {
            previous
        }
    }

    #[proptest(async = "tokio")]
    async fn fragment_transitions_follow_state_machine(
        mut req: CreateQueryWithRefs,
        #[strategy(subsequence(QueryFragmentState::iter().collect::<Vec<_>>(), 1..=6))]
        targets: Vec<QueryFragmentState>,
        #[strategy(vec((option::of(any::<Index>()), any::<Index>()), 0..32))] steps: Vec<(
            Option<Index>,
            Index,
        )>,
    ) {
        let db = Database::for_test().await;
        let (query, mut fragments) = setup(&db, &mut req).await;
        let mut expected = query.state;
        for (only, target) in steps {
            let to = *target.get(&targets);
            let selected = only.map_or(0..fragments.len(), |i| {
                let i = i.index(fragments.len());
                i..i + 1
            });
            for i in selected {
                let from = fragments[i].current_state;
                match fragments[i].with_state(to).update(&db).await {
                    Ok(row) => {
                        assert!(from == to || legal(from, to));
                        fragments[i] = row;
                    }
                    Err(err) => {
                        assert!(from != to && !legal(from, to));
                        assert!(
                            err.to_string()
                                .contains("Invalid query_fragment state transition"),
                            "{err}"
                        );
                    }
                }
                let states: Vec<_> = fragments.iter().map(|f| f.current_state).collect();
                expected = derived(&states, expected);
                let query = query::Entity::find_by_id(query.id)
                    .one(&db)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(query.state, expected);
            }
        }
    }
}
