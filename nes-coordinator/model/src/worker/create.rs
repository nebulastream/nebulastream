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

use crate::error::{ErrorCode, catalog_write};
use crate::name::WorkerName;
use crate::worker::endpoint::NetworkAddr;
use crate::worker::{ActiveModel, DesiredWorkerState, Entity, Model, WorkerState, network_link};
use crate::{Execute, coded_bail};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::{ActiveModelTrait, ColumnTrait, ConnectionTrait, EntityTrait, QueryFilter};
use serde::Deserialize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateWorker {
    pub name: WorkerName,
    pub host_addr: Option<NetworkAddr>,
    pub data_addr: NetworkAddr,
    pub max_operators: Option<i32>,
    pub peers: Vec<WorkerName>,
    pub config: serde_json::Value,
    /// Return the existing worker with this name instead of failing, as with `CREATE WORKER IF NOT EXISTS`.
    /// With either setting, the name is available for registration again only after removal finishes.
    #[serde(default)]
    pub if_not_exists: bool,
}

impl CreateWorker {
    fn to_row(&self, version: Option<String>) -> ActiveModel {
        ActiveModel {
            name: Set(self.name.clone()),
            host_addr: Set(self.host_addr.clone()),
            version: Set(version),
            data_addr: Set(self.data_addr.clone()),
            max_operators: Set(self.max_operators),
            config: Set(self.config.clone()),
            ..Default::default()
        }
    }

    async fn insert_peers(&self, conn: &impl ConnectionTrait) -> Result<()> {
        network_link::Entity::insert_many(self.peers.iter().map(|peer| {
            network_link::ActiveModel {
                source_worker: Set(self.name.clone()),
                target_worker: Set(peer.clone()),
            }
        }))
        .on_empty_do_nothing()
        .exec(conn)
        .await
        .context("failed to insert peers")?;
        Ok(())
    }

    /// Pass the launcher's build for embedded workers and `None` for remote workers.
    pub async fn execute_with_version(
        &self,
        conn: &impl ConnectionTrait,
        version: Option<String>,
    ) -> Result<Model> {
        let worker = match Entity::find_by_id(self.name.clone())
            .one(conn)
            .await
            .context("failed to fetch worker")?
        {
            Some(existing) if existing.desired_state == DesiredWorkerState::Removed => {
                register_again(self.to_row(version), &existing, conn).await?
            }
            Some(existing) if self.if_not_exists => {
                // Create-if-absent, not update, so this request's peers and config have no effect.
                return Ok(existing);
            }
            _ => insert(self.to_row(version), conn).await?,
        };
        self.insert_peers(conn).await?;
        Ok(worker)
    }
}

impl Execute for CreateWorker {
    type Response = Model;

    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        self.execute_with_version(conn, None).await
    }
}

/// A remote worker can repeat its registration after losing the reply.
/// A matching worker can report a new build without changing its state, configuration or links.
#[derive(Debug)]
pub struct JoinWorker {
    pub name: WorkerName,
    pub version: String,
    pub host_addr: NetworkAddr,
    pub data_addr: NetworkAddr,
    pub max_operators: Option<i32>,
}

impl JoinWorker {
    fn matches_addresses_and_capacity(&self, worker: &Model) -> bool {
        worker.host_addr.as_ref() == Some(&self.host_addr)
            && worker.data_addr == self.data_addr
            && worker.max_operators == self.max_operators
    }

    fn to_row(&self) -> ActiveModel {
        ActiveModel {
            name: Set(self.name.clone()),
            host_addr: Set(Some(self.host_addr.clone())),
            version: Set(Some(self.version.clone())),
            data_addr: Set(self.data_addr.clone()),
            max_operators: Set(self.max_operators),
            config: Set(serde_json::json!({})),
            ..Default::default()
        }
    }
}

impl Execute for JoinWorker {
    type Response = Model;

    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        match Entity::find_by_id(self.name.clone())
            .one(conn)
            .await
            .context("failed to fetch worker")?
        {
            None => insert(self.to_row(), conn).await,
            Some(worker) if worker.desired_state == DesiredWorkerState::Removed => {
                register_again(self.to_row(), &worker, conn).await
            }
            Some(worker) if !self.matches_addresses_and_capacity(&worker) => coded_bail!(
                ErrorCode::WorkerAlreadyExists,
                "worker {} is registered with different addresses or capacity",
                self.name
            ),
            Some(worker) if worker.version.as_ref() == Some(&self.version) => Ok(worker),
            Some(worker) => {
                let mut row: ActiveModel = worker.into();
                row.version = Set(Some(self.version.clone()));
                row.update(conn)
                    .await
                    .context("failed to update worker version")
            }
        }
    }
}

async fn insert(row: ActiveModel, conn: &impl ConnectionTrait) -> Result<Model> {
    row.insert(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::WorkerAlreadyExists,
            ErrorCode::UnknownWorker,
        ))
        .context("failed to insert worker")
}

async fn register_again(
    mut registered: ActiveModel,
    removed: &Model,
    conn: &impl ConnectionTrait,
) -> Result<Model> {
    if removed.current_state != WorkerState::Removed {
        coded_bail!(
            ErrorCode::WorkerAlreadyExists,
            "worker {} is still being removed",
            removed.name
        );
    }
    registered.current_state = Set(WorkerState::Pending);
    registered.desired_state = Set(DesiredWorkerState::Active);
    let worker = registered
        .update(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::WorkerAlreadyExists,
            ErrorCode::UnknownWorker,
        ))
        .context("failed to update worker")?;
    network_link::Entity::delete_many()
        .filter(network_link::Column::SourceWorker.eq(removed.name.clone()))
        .exec(conn)
        .await
        .context("failed to delete peers")?;
    Ok(worker)
}

#[cfg(any(test, feature = "testing"))]
mod arbitrary;
