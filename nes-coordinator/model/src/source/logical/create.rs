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
use crate::error::{ErrorCode, catalog_write};
use crate::name::{Identifier, Schema};
use crate::source::logical::{ActiveModel, Entity, Model};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::{ActiveModelTrait, ConnectionTrait, EntityTrait};
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateLogicalSource {
    pub name: Identifier,
    pub schema: Schema,
    /// Return the existing source with this name instead of failing, as with SQL `CREATE ... IF NOT EXISTS`.
    #[serde(default)]
    pub if_not_exists: bool,
}

#[cfg(any(test, feature = "testing"))]
impl proptest::arbitrary::Arbitrary for CreateLogicalSource {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        use proptest::prelude::*;
        any::<Identifier>()
            .prop_map(|name| Self {
                name,
                schema: serde_json::json!({}).try_into().unwrap(),
                if_not_exists: false,
            })
            .boxed()
    }
}

impl Execute for CreateLogicalSource {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        if self.if_not_exists
            && let Some(existing) = Entity::find_by_id(self.name.clone())
                .one(conn)
                .await
                .context("failed to fetch existing logical source")?
        {
            return Ok(existing);
        }
        ActiveModel {
            name: Set(self.name.clone()),
            schema: Set(self.schema.clone().into()),
        }
        .insert(conn)
        .await
        // A logical source has no foreign keys, so the write cannot fail on a missing reference.
        .map_err(catalog_write(
            ErrorCode::SourceAlreadyExists,
            ErrorCode::CatalogWriteRejected,
        ))
        .context("failed to insert logical source")
    }
}
