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
use crate::worker::endpoint::NetworkAddr;
use crate::worker::{self, WorkerState};
use sea_orm::entity::prelude::*;
use sea_orm::sea_query::{Alias, Query, SimpleExpr};
use sea_orm::{DerivePartialModel, FromJsonQueryResult, Set};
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

#[derive(Clone, Debug, PartialEq, Eq, DerivePartialModel)]
#[sea_orm(entity = "Entity", from_query_result)]
pub struct ManagedFragment {
    pub id: QueryFragmentId,
    pub current_state: QueryFragmentState,
    pub desired_state: DesiredQueryFragmentState,
    /// A fragment of the same query is on an `Unreachable` or `Removed` worker.
    #[sea_orm(from_expr = "query_has_lost_worker()")]
    pub lost_worker: bool,
}

fn query_has_lost_worker() -> SimpleExpr {
    let other = Alias::new("other");
    Expr::exists(
        Query::select()
            .expr(Expr::val(1))
            .from_as(Entity, other.clone())
            .inner_join(
                worker::Entity,
                Expr::col((worker::Entity, worker::Column::HostAddr))
                    .equals((other.clone(), Column::HostAddr)),
            )
            .and_where(Expr::col((other, Column::QueryId)).equals((Entity, Column::QueryId)))
            .and_where(
                worker::Column::CurrentState
                    .is_in([WorkerState::Unreachable, WorkerState::Removed]),
            )
            .to_owned(),
    )
}

/// The failure that ended a query: the first fragment that failed, and where it ran.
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
    /// The worker's non-terminal fragments, for the per-worker controller to reconcile.
    pub async fn get_managed(
        conn: &impl ConnectionTrait,
        host: &NetworkAddr,
    ) -> Result<Vec<ManagedFragment>, DbErr> {
        // The desired state is always terminal, so every non-terminal fragment still differs from it.
        Entity::find()
            .filter(Column::HostAddr.eq(host.clone()))
            .filter(Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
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
    use crate::query::query_fragment::{
        self, DesiredQueryFragmentState, QueryFragmentError, QueryFragmentState,
    };
    use crate::query::{CreateQueryWithRefs, free_capacities, setup, walk_one};
    use crate::worker::{self, GetWorker, WorkerState};
    use proptest::sample::{Index, select};
    use sea_orm::{ActiveModelTrait, ActiveValue::Set, EntityTrait};
    use std::collections::HashMap;
    use strum::IntoEnumIterator;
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
    async fn managed_fragments(
        mut req: CreateQueryWithRefs,
        pick: Index,
        #[strategy(select(WorkerState::iter().collect::<Vec<_>>()))] state: WorkerState,
    ) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;
        let host = fragments[0].host_addr.clone();
        let managed = || async {
            let rows = query_fragment::Entity::get_managed(&db, &host)
                .await
                .unwrap();
            rows.into_iter().map(|row| row.id).collect::<Vec<_>>()
        };
        let on_host: Vec<_> = fragments
            .iter()
            .filter(|f| f.host_addr == host)
            .map(|f| f.id)
            .collect();

        assert_eq!(managed().await, on_host);

        let lost = pick.get(&req.workers).host_addr.clone();
        let expected = matches!(state, WorkerState::Unreachable | WorkerState::Removed)
            && fragments.iter().any(|f| f.host_addr == lost);
        worker::ActiveModel {
            host_addr: Set(lost),
            current_state: Set(state),
            ..Default::default()
        }
        .update(&db)
        .await
        .unwrap();
        let rows = query_fragment::Entity::get_managed(&db, &host)
            .await
            .unwrap();
        assert!(rows.iter().all(|row| row.lost_worker == expected));

        walk_one(&fragments[0], QueryFragmentState::Stopped, &db).await;
        assert!(!managed().await.contains(&fragments[0].id));
    }

    #[proptest(async = "tokio")]
    async fn failed_fragment_stops_query(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;
        walk_one(&fragments[0], QueryFragmentState::Failed, &db).await;

        for fragment in &fragments[1..] {
            let row = query_fragment::Entity::find_by_id(fragment.id)
                .one(&db)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.desired_state, DesiredQueryFragmentState::Stopped);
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
