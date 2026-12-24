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

use crate::error::{CodedError, ErrorCode};
use crate::identifier::{QueryFragmentId, QueryId};
use crate::name::WorkerName;
use sea_orm::entity::prelude::*;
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

impl QueryFragmentError {
    pub fn code_and_message(&self) -> (ErrorCode, &str) {
        match self {
            Self::Internal(error) => (error.code, &error.msg),
            // A transport failure has no error code from the worker.
            Self::Transport { msg } => (ErrorCode::WorkerUnreachable, msg),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, DerivePartialModel)]
#[sea_orm(entity = "Entity", from_query_result)]
pub struct ManagedFragment {
    pub id: QueryFragmentId,
    pub current_state: QueryFragmentState,
    pub desired_state: DesiredQueryFragmentState,
}

/// The failure that ended a query: the first fragment that failed, and where it ran.
#[derive(Debug, Clone, Error, PartialEq, Eq, Serialize, Deserialize, FromJsonQueryResult)]
#[error("{worker}: {error}")]
pub struct QueryError {
    pub worker: WorkerName,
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
    pub worker: WorkerName,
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
        from = "Column::Worker",
        to = "crate::worker::Column::Name"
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
        worker: &WorkerName,
    ) -> Result<Vec<ManagedFragment>, DbErr> {
        // The desired state is always terminal, so every non-terminal fragment still differs from it.
        Entity::find()
            .filter(Column::Worker.eq(worker.clone()))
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
    pub worker: WorkerName,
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
    use crate::error::{ErrorCode, code_of};
    use crate::query::query_fragment::{
        self, DesiredQueryFragmentState, QueryFragmentError, QueryFragmentState,
    };
    use crate::query::{CreateQueryWithRefs, free_capacities, setup, setup_refs, walk_one};
    use crate::statement::ParsedStatement;
    use crate::worker::GetWorker;
    use sea_orm::{ActiveModelTrait, ActiveValue::Set, EntityTrait, PaginatorTrait};
    use std::collections::HashMap;
    use test_strategy::proptest;

    #[proptest(async = "tokio")]
    async fn exceeding_capacity_rejected(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        for w in &mut req.workers {
            w.max_operators = Some(w.max_operators.unwrap_or(0));
        }
        let target = &req.query.fragments[0].worker;
        let cap = req
            .workers
            .iter()
            .find(|w| &w.name == target)
            .unwrap()
            .max_operators
            .unwrap();
        req.query.fragments[0].num_operators = cap + 1;

        setup_refs(&db, &mut req).await;
        let statement = ParsedStatement::CreateQuery(req.query);
        let rejected = code_of(statement.execute_with(&db).await);
        assert_eq!(rejected, Some(ErrorCode::CatalogWriteRejected));
        assert_eq!(query_fragment::Entity::find().count(&db).await.unwrap(), 0);
    }

    #[proptest(async = "tokio")]
    async fn creation_reserves_capacity(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let mut used: HashMap<_, i64> = HashMap::new();
        for f in &req.query.fragments {
            *used.entry(f.worker.clone()).or_default() += i64::from(f.num_operators);
        }

        setup(&db, &mut req).await;

        let free = free_capacities(&db).await;
        let stored = GetWorker::all().execute(&db).await.unwrap();
        for w in &req.workers {
            let name = &w.name;
            let u = used.get(name).copied().unwrap_or(0);
            assert_eq!(free[name], w.max_operators.map(|c| i64::from(c) - u));
            let row = stored.iter().find(|row| row.name == *name);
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
    async fn managed_fragments(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let (_, fragments) = setup(&db, &mut req).await;
        let worker = fragments[0].worker.clone();
        let managed = || async {
            let rows = query_fragment::Entity::get_managed(&db, &worker)
                .await
                .unwrap();
            rows.into_iter().map(|row| row.id).collect::<Vec<_>>()
        };
        let on_worker: Vec<_> = fragments
            .iter()
            .filter(|f| f.worker == worker)
            .map(|f| f.id)
            .collect();

        assert_eq!(managed().await, on_worker);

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
