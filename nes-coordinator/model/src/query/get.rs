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

use crate::identifier::QueryId;
use crate::name::Identifier;
use crate::query::query_state::QueryState;
use crate::query::{Column, Entity, QueryWithFragments, query_fragment};
use crate::{Execute, IntoCondition};
use anyhow::Result;
use sea_orm::{ColumnTrait, Condition, ConnectionTrait, EntityTrait, QueryFilter};
use serde::Deserialize;

/// Reads the queries that match every set field, with their fragments only when `with_fragments` is set.
#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct GetQuery {
    pub ids: Option<Vec<QueryId>>,
    pub name: Option<Identifier>,
    /// Matches a query in any of the states.
    pub states: Option<Vec<QueryState>>,
    #[serde(default)]
    pub with_fragments: bool,
}

impl GetQuery {
    pub fn all() -> Self {
        Self::default()
    }

    pub fn with_id(mut self, id: QueryId) -> Self {
        self.ids = Some(vec![id]);
        self
    }

    pub fn with_ids(mut self, ids: Vec<QueryId>) -> Self {
        self.ids = Some(ids);
        self
    }

    pub fn with_name(mut self, name: Identifier) -> Self {
        self.name = Some(name);
        self
    }

    pub fn with_states(mut self, states: impl Into<Vec<QueryState>>) -> Self {
        self.states = Some(states.into());
        self
    }

    pub fn with_fragments(mut self) -> Self {
        self.with_fragments = true;
        self
    }
}

impl IntoCondition for GetQuery {
    fn to_condition(&self) -> Condition {
        Condition::all()
            .add_option(self.ids.clone().map(|ids| Column::Id.is_in(ids)))
            .add_option(self.name.clone().map(|v| Column::Name.eq(v)))
            .add_option(
                self.states
                    .clone()
                    .map(|states| Column::State.is_in(states)),
            )
    }
}

impl Execute for GetQuery {
    type Response = Vec<QueryWithFragments>;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Vec<QueryWithFragments>> {
        let queries = if self.with_fragments {
            Entity::find()
                .filter(self.to_condition())
                .find_with_related(query_fragment::Entity)
                .all(conn)
                .await?
        } else {
            let queries = Entity::find().filter(self.to_condition()).all(conn).await?;
            queries.into_iter().map(|query| (query, vec![])).collect()
        };
        Ok(queries
            .into_iter()
            .map(|(query, fragments)| QueryWithFragments { query, fragments })
            .collect())
    }
}
