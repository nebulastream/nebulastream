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

mod create;
mod drop;
mod get;

pub use create::CreateMlModel;
pub use drop::DropMlModel;
pub use get::GetMlModel;

use sea_orm::entity::prelude::*;

/// A registered ML inference model.
/// Each query plan that uses the model holds a copy of the MLIR body, so dropping the row does not affect running queries.
/// Unlike sources and sinks, `ml_model` has no query relation and no drop guard.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, DeriveEntityModel)]
#[sea_orm(table_name = "ml_model")]
pub struct Model {
    #[sea_orm(primary_key)]
    pub name: String,
    /// The original file on the coordinator's filesystem, kept for `SHOW` output.
    pub path: String,
    #[sea_orm(column_type = "JsonBinary")]
    pub input_schema: Json,
    #[sea_orm(column_type = "JsonBinary")]
    pub output_schema: Json,
    /// The MLIR body, imported from the file once at registration.
    #[serde(skip)]
    #[sea_orm(column_type = "JsonBinary")]
    pub imported: Json,
    /// Where the model runs (`CREATE MODEL ... SET ('GPU' AS DEVICE, ...)`), `{}` for the defaults (on the CPU).
    #[sea_orm(column_type = "JsonBinary")]
    pub execution: Json,
}

#[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
pub enum Relation {}

impl ActiveModelBehavior for ActiveModel {}

#[cfg(test)]
mod tests {
    use crate::Execute;
    use crate::database::Database;
    use crate::error::{ErrorCode, code_of};
    use crate::ml_model::{CreateMlModel, DropMlModel, GetMlModel};
    use test_strategy::proptest;

    #[proptest(async = "tokio")]
    async fn filters_select_one_of_several(req: CreateMlModel) {
        let db = Database::for_test().await;
        let other = CreateMlModel {
            name: format!("{}_", req.name),
            ..req.clone()
        };
        let first = req.execute(&db).await.unwrap();
        assert_eq!(first.path, req.path);
        assert_eq!(first.input_schema, req.input_schema);
        assert_eq!(first.output_schema, req.output_schema);
        assert_eq!(first.imported, req.imported);
        assert_eq!(first.execution, req.execution);
        let second = other.execute(&db).await.unwrap();
        assert_eq!(GetMlModel::all().execute(&db).await.unwrap().len(), 2);

        let by_name = GetMlModel::all().with_name(req.name.clone());
        assert_eq!(by_name.execute(&db).await.unwrap(), [first.clone()]);
        let by_name = DropMlModel::all().with_name(req.name);
        assert_eq!(by_name.execute(&db).await.unwrap(), [first]);
        assert_eq!(DropMlModel::all().execute(&db).await.unwrap(), [second]);
        assert!(GetMlModel::all().execute(&db).await.unwrap().is_empty());
    }

    #[proptest(async = "tokio")]
    async fn name_unique_until_dropped(req: CreateMlModel) {
        let db = Database::for_test().await;
        let created = req.execute(&db).await.unwrap();
        let taken = code_of(req.execute(&db).await);
        assert_eq!(taken, Some(ErrorCode::ModelAlreadyExists));
        let retry = CreateMlModel {
            input_schema: serde_json::json!({"different": "schema"}),
            if_not_exists: true,
            ..req.clone()
        };
        assert_eq!(retry.execute(&db).await.unwrap(), created);
        DropMlModel::all()
            .with_name(req.name.clone())
            .execute(&db)
            .await
            .unwrap();
        req.execute(&db).await.unwrap();
    }
}
