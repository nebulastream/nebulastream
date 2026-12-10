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

//! Adds where a model runs (`CREATE MODEL ... SET ('GPU' AS DEVICE, ...)`) to `ml_model`.
//! Existing models get `{}`, which the worker reads as a model on the CPU.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(MlModel::Table)
                    .add_column(
                        ColumnDef::new(MlModel::Execution)
                            .json_binary()
                            .not_null()
                            .default("{}"),
                    )
                    .to_owned(),
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(MlModel::Table)
                    .drop_column(MlModel::Execution)
                    .to_owned(),
            )
            .await
    }
}

#[derive(DeriveIden)]
enum MlModel {
    Table,
    Execution,
}
