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
//! SQL triggers in the `migration` crate enforce the invariants that span rows:
//!
//! - reject illegal fragment state transitions
//! - derive a query's state, its start and stop timestamps, and the error of its first failed fragment
//! - stop a query's fragments when it fails, fail a removed worker's fragments,
//!   and delete a dropped query once all of its fragments have terminated
//!
//! The requests check the rules that need a readable error,
//! such as a worker's capacity and the drop of a source or sink in use by a non-terminal query.

// madsim's facade of tokio (Cargo.toml: madsim-tokio): tokio itself, or madsim's simulation under --cfg madsim. Named
// tokio here, as a rename in Cargo.toml would: a dependency called tokio would collide with the real tokio of other
// workspace crates in Bazel's crate_universe.
extern crate madsim_tokio as tokio;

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
    /// Like anonymous, but reserved for system-generated connectors such as `NetworkSource`.
    Internal,
}
