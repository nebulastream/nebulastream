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
pub mod query_fragment;
pub(crate) mod query_sink;
pub(crate) mod query_source;
pub mod query_state;
mod stop;

pub use create::CreateQuery;
pub use drop::DropQuery;
pub use get::GetQuery;
pub use query_state::DesiredQueryState;
pub use stop::StopQuery;

use crate::IntoCondition;
use crate::identifier::QueryId;
use crate::name::Identifier;
#[cfg(test)]
use crate::{
    Execute,
    database::Database,
    worker::{GetWorker, endpoint::NetworkAddr},
};
use query_state::QueryState;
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
    let mut queries = Entity::update_many()
        .col_expr(Column::DesiredState, target.into())
        .filter(filters.to_condition())
        .exec_with_returning(conn)
        .await?;
    queries.sort_unstable_by_key(|query| query.id);
    Ok(queries)
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct QueryWithFragments {
    pub query: Model,
    pub fragments: Vec<query_fragment::Model>,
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
    setup_refs(db, req).await;
    let created = req.query.execute(db).await.unwrap();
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
    target: query_fragment::QueryFragmentState,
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
    use crate::query::query_fragment::{
        self, DesiredQueryFragmentState, QueryError, QueryFragmentError, QueryFragmentState,
        QueryFragmentTransition,
    };
    use crate::query::query_state::QueryState;
    use crate::query::{
        self, CreateQuery, CreateQueryWithRefs, DesiredQueryState, DropQuery, GetQuery, StopQuery,
        free_capacities, query_sink, query_source, setup, setup_refs, walk_all, walk_one,
    };
    use crate::sink::{self, DropSink};
    use crate::source::physical::{self, DropPhysicalSource};
    use crate::statement::ParsedStatement;
    use crate::worker::DropWorker;
    use crate::{ConnectorKind, Execute};
    use proptest::collection::vec;
    use proptest::option;
    use proptest::prelude::any;
    use proptest::sample::{Index, subsequence};
    use sea_orm::{ActiveModelTrait, ActiveValue::Set, EntityTrait, Iterable, PaginatorTrait};
    use test_strategy::proptest;
    use uuid::Uuid;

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
        let json = serde_json::to_value(&created).unwrap();
        assert_eq!(json["desired_state"], "Completed");
        assert!(json.get("dropped").is_none());
        assert!(created.error.is_none());
        assert!(created.start_timestamp.is_none());
        assert!(created.stop_timestamp.is_none());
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

    #[proptest(async = "tokio")]
    async fn drop_deletes_after_termination(mut req: CreateQueryWithRefs, fail_first: bool) {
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
            walk_one(fragment, QueryFragmentState::Stopped, &db).await;
            let rows = by_id.clone().with_fragments().execute(&db).await.unwrap();
            let [row] = rows.as_slice() else {
                panic!("a dropped query with a running fragment must stay");
            };
            assert!(
                row.fragments
                    .iter()
                    .all(|f| f.desired_state == DesiredQueryFragmentState::Stopped)
            );
        }
        // The write still returns its row, although the trigger deletes the query and the fragment with it.
        last.with_state(QueryFragmentState::Stopped)
            .update(&db)
            .await
            .unwrap();
        assert!(by_id.execute(&db).await.unwrap().is_empty());
        assert_eq!(query_fragment::Entity::find().count(&db).await.unwrap(), 0);
    }

    #[proptest(async = "tokio")]
    async fn drop_deletes_terminated_query(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        walk_all(&fragments, QueryFragmentState::Completed, &db).await;
        let by_id = GetQuery::all().with_id(created.id);

        let dropped = DropQuery::all()
            .with_filters(by_id.clone())
            .execute(&db)
            .await
            .unwrap();
        assert_eq!(dropped.len(), 1);
        assert!(by_id.execute(&db).await.unwrap().is_empty());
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
        let created = req.query.execute(&db).await.unwrap().query;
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

    #[proptest(async = "tokio")]
    async fn query_error_keeps_first_failure(mut req: CreateQueryWithRefs, internal: bool) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;
        let error = |idx: usize| {
            let msg = format!("boom{idx}");
            if internal {
                QueryFragmentError::Internal(CodedError::new(ErrorCode::PlacementFailure, msg))
            } else {
                QueryFragmentError::Transport { msg }
            }
        };

        for (idx, frag) in fragments.iter().enumerate() {
            let mut update: query_fragment::ActiveModel = frag.clone().into();
            update.apply_transition(QueryFragmentTransition::failed_now(error(idx)));
            update.update(&db).await.unwrap();
        }

        let query = query::Entity::find_by_id(fragments[0].query_id)
            .one(&db)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(query.state, QueryState::Failed);

        assert_eq!(
            query.error,
            Some(QueryError {
                host_addr: fragments[0].host_addr.clone(),
                error: error(0),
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

        let taken = code_of(req.query.execute(&db).await);
        assert_eq!(taken, Some(ErrorCode::QueryAlreadyRegistered));
        let retry = CreateQuery {
            if_not_exists: true,
            ..req.query.clone()
        };
        assert_eq!(retry.execute(&db).await.unwrap().query, first);

        DropQuery::all()
            .with_filters(GetQuery::all().with_id(first.id))
            .execute(&db)
            .await
            .unwrap();
        let second = req.query.execute(&db).await.unwrap().query;
        assert_ne!(second.id, first.id);
        assert_eq!(retry.execute(&db).await.unwrap().query, second);

        let mut dropped = first;
        dropped.desired_state = DesiredQueryState::Dropped;
        let mut stopped = second;
        stopped.desired_state = DesiredQueryState::Stopped;
        assert_eq!(
            StopQuery::all().execute(&db).await.unwrap(),
            [dropped, stopped]
        );
    }

    #[proptest(async = "tokio")]
    async fn queries_are_independent(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        // The second query reuses the fragments of the first, so the workers need room for them twice.
        req.workers.iter_mut().for_each(|w| w.max_operators = None);
        let (first, first_fragments) = setup(&db, &mut req).await;
        let second = CreateQuery {
            name: Some(Identifier::parse("Second").unwrap()),
            ..req.query.clone()
        };
        let second = second.execute(&db).await.unwrap();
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
        assert_eq!(found[0].query, second.query);
        assert!(
            found[0]
                .fragments
                .iter()
                .all(|f| second.fragments.contains(f))
        );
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
        setup_refs(db, &mut req).await;
        let code = |query: CreateQuery| async move {
            code_of(ParsedStatement::CreateQuery(query).execute_with(db).await)
        };
        let valid = req.query;
        let incomplete = [
            CreateQuery {
                fragments: vec![],
                ..valid.clone()
            },
            CreateQuery {
                source_ids: [].into(),
                ..valid.clone()
            },
            CreateQuery {
                sink_ids: [].into(),
                ..valid.clone()
            },
        ];
        for query in incomplete {
            assert_eq!(code(query).await, Some(ErrorCode::QueryInvalid));
        }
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
    async fn stop_survives_worker_loss(mut req: CreateQueryWithRefs, stop_first: bool) {
        let db = Database::for_test().await;
        req.kind = ConnectorKind::Shared;
        req.query.fragments.truncate(1);
        let (_, fragments) = setup(&db, &mut req).await;
        let stop = StopQuery::all();
        if stop_first {
            stop.execute(&db).await.unwrap();
        }
        DropWorker::new(fragments[0].host_addr.clone())
            .execute(&db)
            .await
            .unwrap()
            .unwrap();
        let rows = GetQuery::all().with_fragments();
        if !stop_first {
            let failed = rows.execute(&db).await.unwrap();
            assert_eq!(failed[0].query.desired_state, DesiredQueryState::Completed);
            stop.execute(&db).await.unwrap();
        }
        let before = rows.execute(&db).await.unwrap();
        assert_eq!(before[0].query.state, QueryState::Failed);
        assert_eq!(before[0].query.desired_state, DesiredQueryState::Stopped);
        assert_eq!(
            before[0].fragments[0].desired_state,
            DesiredQueryFragmentState::Stopped
        );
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
