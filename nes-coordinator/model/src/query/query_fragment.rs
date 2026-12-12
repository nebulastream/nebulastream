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

use crate::error::CodedError;
use crate::identifier::{QueryFragmentId, QueryId};
use crate::query::query_state::StopMode;
use crate::worker::endpoint::NetworkAddr;
use sea_orm::entity::prelude::*;
use sea_orm::{DerivePartialModel, FromJsonQueryResult, QueryOrder, Set};
use serde::{Deserialize, Serialize};
use strum::Display;
use thiserror::Error;

#[derive(Debug, Clone, Error, PartialEq, Eq, Serialize, Deserialize, FromJsonQueryResult)]
pub enum QueryFragmentError {
    #[error("Internal worker error; code: {}, msg: {}", .0.code as u16, .0.msg)]
    Internal(CodedError),
    #[error("Worker communication error: {msg}")]
    Transport { msg: String },
}

/// The controller reads the fragment and its placement's stop mode together so they reflect the same catalog state.
#[derive(Clone, Debug, PartialEq, Eq, DerivePartialModel)]
#[sea_orm(entity = "Entity", from_query_result)]
pub struct ManagedFragment {
    pub id: QueryFragmentId,
    pub current_state: QueryFragmentState,
    pub desired_state: DesiredQueryFragmentState,
    #[sea_orm(from_expr = "crate::query::Column::StopMode")]
    pub stop_mode: Option<StopMode>,
}

/// The first failure that the catalog receives determines the query error, regardless of worker timestamps.
#[derive(Debug, Clone, Error, PartialEq, Eq, Serialize, Deserialize, FromJsonQueryResult)]
#[error("{host_addr}: {error}")]
pub struct QueryError {
    pub host_addr: NetworkAddr,
    pub error: QueryFragmentError,
}

/// One execution unit of a query, placed on a single worker.
/// Its operators count against the worker's capacity until it terminates.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "query_fragment")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = true)]
    pub id: QueryFragmentId,
    pub query_id: QueryId,
    pub host_addr: NetworkAddr,
    #[sea_orm(column_type = "VarBinary(StringLen::None)")]
    #[serde(skip)]
    pub plan: Vec<u8>,
    pub num_operators: i32,
    pub current_state: QueryFragmentState,
    pub desired_state: DesiredQueryFragmentState,
    pub start_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    pub stop_timestamp: Option<chrono::DateTime<chrono::Utc>>,
    #[sea_orm(column_type = "JsonBinary")]
    pub error: Option<QueryFragmentError>,
    pub last_observed_at: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::query::Entity",
        from = "Column::QueryId",
        to = "crate::query::Column::Id"
    )]
    Query,
    #[sea_orm(
        belongs_to = "crate::worker::Entity",
        from = "Column::HostAddr",
        to = "crate::worker::Column::HostAddr"
    )]
    Worker,
}

impl Related<crate::query::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Query.def()
    }
}

impl Related<crate::worker::Entity> for Entity {
    fn to() -> RelationDef {
        Relation::Worker.def()
    }
}

impl ActiveModelBehavior for ActiveModel {}

/// The state to move a fragment to, with the required columns of that state.
/// A terminal transition may also set the start timestamp, because a short fragment can finish before the controller observes it running.
/// CHECK constraints reject a row without the required columns of its state.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueryFragmentTransition {
    Pending,
    Started,
    Running {
        start_timestamp: chrono::DateTime<chrono::Utc>,
    },
    Completed {
        start_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        stop_timestamp: chrono::DateTime<chrono::Utc>,
    },
    Stopped {
        start_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        stop_timestamp: chrono::DateTime<chrono::Utc>,
    },
    Failed {
        start_timestamp: Option<chrono::DateTime<chrono::Utc>>,
        stop_timestamp: chrono::DateTime<chrono::Utc>,
        error: QueryFragmentError,
    },
}

impl QueryFragmentTransition {
    pub fn failed_now(error: QueryFragmentError) -> Self {
        Self::Failed {
            start_timestamp: None,
            stop_timestamp: chrono::Utc::now(),
            error,
        }
    }
}

impl ActiveModel {
    /// A terminal transition without a start timestamp keeps the row's existing start timestamp.
    pub fn apply_transition(&mut self, transition: QueryFragmentTransition) {
        match transition {
            QueryFragmentTransition::Pending => {
                self.current_state = Set(QueryFragmentState::Pending);
            }
            QueryFragmentTransition::Started => {
                self.current_state = Set(QueryFragmentState::Started);
            }
            QueryFragmentTransition::Running { start_timestamp } => {
                self.current_state = Set(QueryFragmentState::Running);
                self.start_timestamp = Set(Some(start_timestamp));
            }
            QueryFragmentTransition::Completed {
                start_timestamp,
                stop_timestamp,
            } => {
                self.current_state = Set(QueryFragmentState::Completed);
                self.set_start_if_known(start_timestamp);
                self.stop_timestamp = Set(Some(stop_timestamp));
            }
            QueryFragmentTransition::Stopped {
                start_timestamp,
                stop_timestamp,
            } => {
                self.current_state = Set(QueryFragmentState::Stopped);
                self.set_start_if_known(start_timestamp);
                self.stop_timestamp = Set(Some(stop_timestamp));
            }
            QueryFragmentTransition::Failed {
                start_timestamp,
                stop_timestamp,
                error,
            } => {
                self.current_state = Set(QueryFragmentState::Failed);
                self.set_start_if_known(start_timestamp);
                self.stop_timestamp = Set(Some(stop_timestamp));
                self.error = Set(Some(error));
            }
        }
    }

    fn set_start_if_known(&mut self, start_timestamp: Option<chrono::DateTime<chrono::Utc>>) {
        if let Some(start_timestamp) = start_timestamp {
            self.start_timestamp = Set(Some(start_timestamp));
        }
    }
}

impl Model {
    #[cfg(test)]
    pub(crate) fn with_state(&self, state: QueryFragmentState) -> ActiveModel {
        let transition = match state {
            QueryFragmentState::Pending => QueryFragmentTransition::Pending,
            QueryFragmentState::Started => QueryFragmentTransition::Started,
            QueryFragmentState::Running => QueryFragmentTransition::Running {
                start_timestamp: chrono::Utc::now(),
            },
            QueryFragmentState::Completed => QueryFragmentTransition::Completed {
                start_timestamp: None,
                stop_timestamp: chrono::Utc::now(),
            },
            QueryFragmentState::Stopped => QueryFragmentTransition::Stopped {
                start_timestamp: None,
                stop_timestamp: chrono::Utc::now(),
            },
            QueryFragmentState::Failed => {
                QueryFragmentTransition::failed_now(QueryFragmentError::Transport {
                    msg: "test".into(),
                })
            }
        };
        let mut fragment: ActiveModel = self.clone().into();
        fragment.apply_transition(transition);
        fragment
    }
}

impl Entity {
    /// The worker's non-terminal fragments in ascending ID order, for the controller to reconcile.
    pub async fn get_managed(
        conn: &impl ConnectionTrait,
        host: &NetworkAddr,
    ) -> Result<Vec<ManagedFragment>, DbErr> {
        // The desired state is always terminal, so every non-terminal fragment still differs from it.
        Entity::find()
            .inner_join(crate::query::Entity)
            .filter(Column::HostAddr.eq(host.clone()))
            .filter(Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
            .order_by_asc(Column::Id)
            .into_partial_model::<ManagedFragment>()
            .all(conn)
            .await
    }

    pub async fn mark_observed(
        conn: &impl ConnectionTrait,
        ids: Vec<QueryFragmentId>,
    ) -> Result<(), DbErr> {
        Entity::update_many()
            .col_expr(Column::LastObservedAt, chrono::Utc::now().into())
            .filter(Column::Id.is_in(ids))
            .exec(conn)
            .await
            .map(|_| ())
    }
}

/// The planner assigns a worker to each fragment before the catalog assigns a fragment ID.
#[derive(Clone, Debug, Deserialize)]
pub struct CreateQueryFragment {
    pub host_addr: NetworkAddr,
    pub plan: Vec<u8>,
    pub num_operators: i32,
}

/// Observed lifecycle state of a fragment.
/// NOTE: The declaration order follows the lifecycle (Pending < Started < Running < terminal), and the state-walk tests rely on it.
/// A database trigger rejects illegal transitions and compares the states by name, so a new or renamed state needs a change there too.
#[derive(
    Clone,
    Copy,
    Debug,
    Display,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Serialize,
    Deserialize,
    EnumIter,
    DeriveActiveEnum,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum QueryFragmentState {
    Pending,
    Started,
    Running,
    Completed,
    Stopped,
    Failed,
}

#[derive(
    Clone, Copy, Debug, Display, PartialEq, Eq, Serialize, Deserialize, EnumIter, DeriveActiveEnum,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum DesiredQueryFragmentState {
    /// Run until the input ends, the default for a new fragment.
    Completed,
    /// Stop at the current position, for a stopped or dropped query and for the other fragments of a failed query.
    Stopped,
}

impl QueryFragmentState {
    pub const TERMINAL: [Self; 3] = [Self::Completed, Self::Stopped, Self::Failed];

    pub fn is_terminal(self) -> bool {
        Self::TERMINAL.contains(&self)
    }
}

#[cfg(test)]
mod tests {
    use crate::Execute;
    use crate::database::Database;
    use crate::query::arbitrary::WorkerLoss;
    use crate::query::query_fragment::{
        self, DesiredQueryFragmentState, ManagedFragment, QueryFragmentError, QueryFragmentState,
    };
    use crate::query::query_state::{
        DesiredQueryState::{Completed, Dropped, Stopped},
        StopMode::{Graceful, Hard},
    };
    use crate::query::{
        self, CreateQueryWithRefs, DropQuery, GetQuery, StopQuery, free_capacities, setup, walk_one,
    };
    use crate::worker::{self, GetWorker, WorkerState, endpoint::NetworkAddr};
    use sea_orm::{ActiveModelTrait, ActiveValue::Set};
    use std::collections::HashMap;
    use test_strategy::proptest;

    #[proptest(async = "tokio")]
    async fn creation_reserves_capacity(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let mut used: HashMap<_, i64> = HashMap::new();
        for f in &req.query.fragments {
            *used.entry(f.host_addr.clone()).or_default() += i64::from(f.num_operators);
        }

        setup(&db, &mut req).await;

        let free = free_capacities(&db).await;
        let stored = GetWorker::all().execute(&db).await.unwrap();
        for w in &req.workers {
            let u = used.get(&w.host_addr).copied().unwrap_or(0);
            assert_eq!(
                free[&w.host_addr],
                w.max_operators.map(|c| i64::from(c) - u)
            );
            let row = stored.iter().find(|row| row.host_addr == w.host_addr);
            assert_eq!(row.unwrap().max_operators, w.max_operators);
        }
    }

    #[proptest(async = "tokio")]
    async fn zero_capacity(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        for w in &mut req.workers {
            w.max_operators = Some(0);
        }
        for f in &mut req.query.fragments {
            f.num_operators = 0;
        }
        setup(&db, &mut req).await;
    }

    #[proptest(async = "tokio")]
    async fn worker_loss_escalates_only_the_affected_query(case: WorkerLoss, restart: bool) {
        let db = Database::for_test().await;
        let [lost, affected, control] = case.setup(&db).await;
        let managed = async |host: &NetworkAddr| {
            query_fragment::Entity::get_managed(&db, host)
                .await
                .unwrap()
        };
        let check = async |intent, [affected_mode, control_mode]: [_; 2]| {
            let rows = crate::get_all::<query::Entity>(&GetQuery::all(), &db)
                .await
                .unwrap();
            let expected_rows = [(&affected, affected_mode), (&control, control_mode)];
            assert_eq!(rows.len(), expected_rows.len());
            for (row, (fragment, mode)) in rows.iter().zip(expected_rows) {
                assert_eq!(row.id, fragment.query_id);
                assert_eq!(row.desired_state, intent);
                assert_eq!(row.stop_mode, mode);
            }
            let desired_state = match intent {
                Completed => DesiredQueryFragmentState::Completed,
                Stopped | Dropped => DesiredQueryFragmentState::Stopped,
            };
            let expected = |fragment: &query_fragment::Model, stop_mode| ManagedFragment {
                id: fragment.id,
                current_state: fragment.current_state,
                desired_state,
                stop_mode,
            };
            assert_eq!(
                managed(&lost.host_addr).await,
                [expected(&lost, affected_mode)]
            );
            assert_eq!(
                managed(&affected.host_addr).await,
                expected_rows.map(|(fragment, mode)| expected(fragment, mode))
            );
            rows
        };
        let intent = if case.drop_query { Dropped } else { Stopped };
        let request = async |modes| {
            let reply = if case.drop_query {
                DropQuery::all().execute(&db).await
            } else {
                StopQuery::all().execute(&db).await
            };
            assert_eq!(reply.unwrap(), check(intent, modes).await);
        };

        let escalated = [Some(Hard), Some(Graceful)];
        check(Completed, [None; 2]).await;
        if !case.loss_first {
            request([Some(Graceful); 2]).await;
        }
        let mut worker = worker::ActiveModel {
            host_addr: Set(lost.host_addr.clone()),
            current_state: Set(case.loss),
            ..Default::default()
        };
        worker.clone().update(&db).await.unwrap();
        if case.loss_first {
            check(Completed, [None; 2]).await;
        } else {
            check(intent, escalated).await;
        }
        request(escalated).await;

        if restart && case.loss == WorkerState::Unreachable {
            assert_eq!(worker::Entity::reset_unreachable(&db).await.unwrap(), 1);
            check(intent, escalated).await;
        }
        // The returning fragment could wait forever if it tried to flush to a peer that already stopped.
        let pending = managed(&lost.host_addr).await;
        walk_one(&affected, QueryFragmentState::Stopped, &db).await;
        worker.current_state = Set(WorkerState::Active);
        worker.update(&db).await.unwrap();
        assert_eq!(managed(&lost.host_addr).await, pending);
        let dropped = DropQuery::all().execute(&db).await.unwrap();
        assert_eq!(dropped[0].stop_mode, Some(Hard));
        assert_eq!(StopQuery::all().execute(&db).await.unwrap(), dropped);
        assert_eq!(managed(&lost.host_addr).await, pending);
    }

    #[proptest(async = "tokio")]
    async fn fragment_failure_requests_hard_stop_for_peers(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (created, fragments) = setup(&db, &mut req).await;
        let (first, peers) = fragments.split_first().unwrap();
        walk_one(first, QueryFragmentState::Failed, &db).await;

        let rows = GetQuery::all().execute(&db).await.unwrap();
        let [failed] = rows.as_slice() else {
            panic!("expected exactly one query");
        };
        assert_eq!(failed.query.stop_mode, Some(Hard));
        assert_eq!(failed.query.desired_state, created.desired_state);
        for worker in &req.workers {
            let managed = query_fragment::Entity::get_managed(&db, &worker.host_addr)
                .await
                .unwrap();
            let expected: Vec<_> = peers
                .iter()
                .filter(|f| f.host_addr == worker.host_addr)
                .map(|f| ManagedFragment {
                    id: f.id,
                    current_state: f.current_state,
                    desired_state: DesiredQueryFragmentState::Stopped,
                    stop_mode: Some(Hard),
                })
                .collect();
            assert_eq!(managed, expected);
        }
    }

    #[proptest(async = "tokio")]
    async fn running_and_stopped_need_timestamps(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;

        let mut update: query_fragment::ActiveModel = fragments[0].clone().into();
        update.current_state = Set(QueryFragmentState::Started);
        update = update.save(&db).await.unwrap();

        update.current_state = Set(QueryFragmentState::Running);
        assert!(update.clone().save(&db).await.is_err());

        update.start_timestamp = Set(Some(chrono::Utc::now()));
        update = update.save(&db).await.unwrap();

        update.current_state = Set(QueryFragmentState::Stopped);
        assert!(update.clone().save(&db).await.is_err());

        update.stop_timestamp = Set(Some(chrono::Utc::now()));
        update.save(&db).await.unwrap();
    }

    #[proptest(async = "tokio")]
    async fn failed_needs_stop_and_error(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;

        let mut update: query_fragment::ActiveModel = fragments[0].clone().into();
        update.current_state = Set(QueryFragmentState::Started);
        update = update.save(&db).await.unwrap();

        update.current_state = Set(QueryFragmentState::Running);
        update.start_timestamp = Set(Some(chrono::Utc::now()));
        update = update.save(&db).await.unwrap();

        update.current_state = Set(QueryFragmentState::Failed);
        update.stop_timestamp = Set(Some(chrono::Utc::now()));
        assert!(update.clone().save(&db).await.is_err());
        update.stop_timestamp = Set(None);
        update.error = Set(Some(QueryFragmentError::Transport {
            msg: "error".into(),
        }));
        assert!(update.clone().save(&db).await.is_err());
        update.stop_timestamp = Set(Some(chrono::Utc::now()));
        update.save(&db).await.unwrap();
    }
}
