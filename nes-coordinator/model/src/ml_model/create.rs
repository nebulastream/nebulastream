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
use crate::ml_model::{ActiveModel, Entity, Model};
use anyhow::{Context, Result};
use sea_orm::ActiveValue::Set;
use sea_orm::entity::prelude::*;
use serde::Deserialize;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CreateMlModel {
    pub name: String,
    pub path: String,
    pub input_schema: Json,
    pub output_schema: Json,
    #[serde(default)]
    pub imported: serde_json::Value,
    /// Where the model runs, see `Model::execution`.
    #[serde(default = "empty_object")]
    pub execution: serde_json::Value,
    /// Return the existing model with this name instead of failing, as with SQL `CREATE ... IF NOT EXISTS`.
    #[serde(default)]
    pub if_not_exists: bool,
}

fn empty_object() -> serde_json::Value {
    serde_json::json!({})
}

#[cfg(any(test, feature = "testing"))]
impl proptest::arbitrary::Arbitrary for CreateMlModel {
    type Parameters = ();
    type Strategy = proptest::strategy::BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        use proptest::strategy::Strategy;
        ("[a-z][a-z0-9_]{2,29}", "/[a-z]{1,8}/[a-z]{1,8}\\.onnx")
            .prop_map(|(name, path)| Self {
                name,
                path,
                input_schema: serde_json::json!({}),
                output_schema: serde_json::json!({}),
                imported: serde_json::json!({}),
                execution: serde_json::json!({}),
                if_not_exists: false,
            })
            .boxed()
    }
}

impl Execute for CreateMlModel {
    type Response = Model;
    async fn execute(&self, conn: &impl ConnectionTrait) -> Result<Model> {
        if self.if_not_exists
            && let Some(existing) = Entity::find_by_id(&self.name)
                .one(conn)
                .await
                .context("failed to fetch existing ml_model")?
        {
            return Ok(existing);
        }
        ActiveModel {
            name: Set(self.name.clone()),
            path: Set(self.path.clone()),
            input_schema: Set(self.input_schema.clone()),
            output_schema: Set(self.output_schema.clone()),
            imported: Set(self.imported.clone()),
            execution: Set(self.execution.clone()),
        }
        .insert(conn)
        .await
        .map_err(catalog_write(
            ErrorCode::ModelAlreadyExists,
            ErrorCode::CatalogWriteRejected,
        ))
        .context("failed to insert ml_model")
    }
}
