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

//! Renames `physical_source.parser_config` to `input_formatter_config`, after the input formatter that the column configures.
//! The rename keeps the stored configs, so an existing catalog keeps its sources.

use sea_orm_migration::prelude::*;

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        rename(
            manager,
            PhysicalSource::ParserConfig,
            PhysicalSource::InputFormatterConfig,
        )
        .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        rename(
            manager,
            PhysicalSource::InputFormatterConfig,
            PhysicalSource::ParserConfig,
        )
        .await
    }
}

async fn rename(
    manager: &SchemaManager<'_>,
    from: PhysicalSource,
    to: PhysicalSource,
) -> Result<(), DbErr> {
    manager
        .alter_table(
            Table::alter()
                .table(PhysicalSource::Table)
                .rename_column(from, to)
                .to_owned(),
        )
        .await
}

#[derive(DeriveIden)]
enum PhysicalSource {
    Table,
    ParserConfig,
    InputFormatterConfig,
}
