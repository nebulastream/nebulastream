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

use crate::Execute;
use crate::query::{self, DesiredQueryState, GetQuery};
use anyhow::Result;
use sea_orm::ConnectionTrait;
use serde::Deserialize;

/// Releases each query's name immediately and requests a stop for its fragments.
/// The catalog deletes the query, its fragments and its owned sources and sinks once all fragments terminate.
/// The reply includes queries that the catalog deleted in this transaction.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct DropQuery {
    #[serde(default)]
    pub filters: GetQuery,
}

impl DropQuery {
    pub fn all() -> Self {
        Self::default()
    }

    pub fn with_filters(mut self, filters: GetQuery) -> Self {
        self.filters = filters;
        self
    }
}

impl Execute for DropQuery {
    type Response = Vec<query::Model>;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Vec<query::Model>> {
        query::stop_or_drop(&self.filters, DesiredQueryState::Dropped, conn).await
    }
}
