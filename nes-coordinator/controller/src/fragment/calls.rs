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

//! Each start and stop runs as a separate task, so a long compile or a slow stop delays neither the status requests nor the other calls.

use crate::config::MAX_FAILED_STARTS;
use crate::worker_client::remote::worker_rpc_service::nes::{
    SerializableQueryId, SerializableQueryPlan,
};
use crate::worker_client::{CallError, WorkerClient};
use model::database::Database;
use model::error::{CodedError, ErrorCode};
use model::identifier::QueryFragmentId;
use model::query::query_fragment::{self, DesiredQueryFragmentState, QueryFragmentError};
use prost::Message;
use sea_orm::EntityTrait;
use std::time::Duration;
use tokio_retry2::strategy::FixedInterval;
use tokio_retry2::{Retry, RetryError};
use tracing::warn;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Call {
    Start(QueryFragmentId),
    Stop(QueryFragmentId),
}

impl Call {
    /// A start's result is final, because the task repeats a start that fails transiently.
    pub(crate) async fn execute<T: WorkerClient>(
        self,
        client: T,
        db: Database,
        retry_delay: Duration,
    ) -> Result<(), CallError> {
        match self {
            Self::Start(id) => {
                // Each attempt checks whether the fragment still needs a start.
                // Starting a new task each round would reset the retry limit.
                let delays = FixedInterval::new(retry_delay).take(MAX_FAILED_STARTS - 1);
                Retry::spawn(delays, || try_start(&client, &db, id)).await
            }
            Self::Stop(id) => client.stop(id).await,
        }
    }
}

async fn try_start<T: WorkerClient>(
    client: &T,
    db: &Database,
    id: QueryFragmentId,
) -> Result<(), RetryError<CallError>> {
    let started = async {
        let row = query_fragment::Entity::find_by_id(id)
            .one(db)
            .await
            .map_err(|err| {
                CallError::Transient(QueryFragmentError::Transport {
                    msg: err.to_string(),
                })
            })?;
        let Some(row) = row.filter(|row| {
            row.desired_state == DesiredQueryFragmentState::Completed
                && !row.current_state.is_terminal()
        }) else {
            return Ok(());
        };
        let mut plan = SerializableQueryPlan::decode(row.plan.as_slice()).map_err(|err| {
            CallError::Permanent(QueryFragmentError::Internal(CodedError::new(
                ErrorCode::UnknownException,
                format!("failed to decode stored query plan: {err}"),
            )))
        })?;
        // The stored plan has no id, and the worker identifies the plan by the fragment's id.
        plan.query_id = Some(SerializableQueryId { id: *id });
        client.start(plan).await
    };
    started.await.map_err(|err| match err {
        CallError::Transient(err) => {
            warn!(fragment = %id, error = %err, "start failed");
            RetryError::transient(CallError::Transient(err))
        }
        err => RetryError::permanent(err),
    })
}
