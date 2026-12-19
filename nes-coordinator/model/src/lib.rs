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

//! Data model of the coordinator catalog, which holds the state of a NebulaStream deployment.
//!
//! ```mermaid
//! erDiagram
//!     logical_source  |o--o{ physical_source : binds
//!     worker          ||--o{ physical_source : hosts
//!     worker          ||--o{ sink            : hosts
//!     worker          ||--o{ query_fragment  : hosts
//!     query           ||--o{ query_fragment  : has
//!     query           ||--o{ query_source    : references
//!     query           ||--o{ query_sink      : references
//!     physical_source ||--o{ query_source    : "referenced by"
//!     sink            ||--o{ query_sink      : "referenced by"
//!     query           |o--o{ physical_source : owns
//!     query           |o--o{ sink            : owns
//!     worker          ||..o{ network_link    : "endpoint (no FK)"
//! ```
//!
//! The diagram leaves out `ml_model`, which has no relationships.
//!
//! # Triggers
//!
//! SQL triggers enforce rules that apply to every catalog writer.
//! They protect connector ownership, reject illegal fragment transitions and derive query state from fragments.
//! For example, when a worker is removed, the catalog marks its active fragments as failed.
//! It requests a stop for the remaining fragments of each affected query without changing the query's desired state.
//!
//! The model checks rules that need context in the error message,
//! such as how many operators a placement needs and how many slots a worker has left.

pub mod database;
pub mod error;
pub mod format;
pub mod identifier;
pub mod ml_model;
pub mod name;
pub mod query;
pub mod request;
pub mod sink;
/// Sources, split into a logical source with a name and a shared schema, and the physical sources on workers that feed it.
pub mod source {
    pub mod logical;
    pub mod physical;
}
pub mod statement;
pub mod worker;

use anyhow::Result;
use sea_orm::entity::prelude::*;
use sea_orm::{Condition, ConnectionTrait, Iterable, QueryOrder};
use serde::{Deserialize, Serialize};
use strum::Display;

/// Builds the row filter of read and delete requests.
pub trait IntoCondition {
    fn to_condition(&self) -> Condition;
}

/// Reads the matching rows in the order of their primary key, because SQL guarantees no order without an `ORDER BY`.
pub(crate) async fn get_all<E: EntityTrait>(
    filter: &impl IntoCondition,
    conn: &impl ConnectionTrait,
) -> Result<Vec<E::Model>, DbErr> {
    let select = E::find().filter(filter.to_condition());
    E::PrimaryKey::iter()
        .fold(select, |select, key| select.order_by_asc(key.into_column()))
        .all(conn)
        .await
}

pub(crate) async fn drop_all<E: EntityTrait>(
    filter: &impl IntoCondition,
    conn: &impl ConnectionTrait,
) -> Result<Vec<E::Model>, DbErr> {
    E::delete_many()
        .filter(filter.to_condition())
        .exec_with_returning(conn)
        .await
}

/// NOTE: A request that writes several rows leaves partial state on failure when it runs on a plain connection.
/// A transaction makes it atomic, and several requests can share one:
/// ```ignore
/// let txn = db.begin().await?;
/// first.execute(&txn).await?;
/// second.execute(&txn).await?;
/// txn.commit().await?;
/// ```
pub trait Execute {
    type Response;
    fn execute(&self, conn: &impl ConnectionTrait) -> impl Future<Output = Result<Self::Response>>;
}

/// Ownership model for a source or sink.
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, Display, EnumIter, DeriveActiveEnum, Serialize, Deserialize,
)]
#[sea_orm(rs_type = "String", db_type = "Text", rename_all = "PascalCase")]
pub enum ConnectorKind {
    /// User-managed and outlives any single query.
    Shared,
    /// Created for one query and deleted together with it.
    Anonymous,
    /// The catalog deletes internal network sources and sinks when it replaces a placement.
    Internal,
}
