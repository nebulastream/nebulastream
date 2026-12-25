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

use crate::name::WorkerName;
use sea_orm::entity::prelude::*;

/// A directed network edge between two workers.
///
/// Both columns refer to worker names without a foreign key,
/// so that a link can be declared before or independently of the registration of its workers.
/// For the same reason, removing a worker keeps its links as dangling edges.
/// Query planning resolves links against the live worker set and ignores dangling ones.
#[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
#[sea_orm(table_name = "network_link")]
pub struct Model {
    #[sea_orm(primary_key, auto_increment = false)]
    pub source_worker: WorkerName,
    #[sea_orm(primary_key, auto_increment = false)]
    pub target_worker: WorkerName,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {
    #[sea_orm(
        belongs_to = "crate::worker::Entity",
        from = "Column::SourceWorker",
        to = "crate::worker::Column::Name"
    )]
    SourceWorker,
    #[sea_orm(
        belongs_to = "crate::worker::Entity",
        from = "Column::TargetWorker",
        to = "crate::worker::Column::Name"
    )]
    TargetWorker,
}

impl ActiveModelBehavior for ActiveModel {}
