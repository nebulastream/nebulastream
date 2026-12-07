use sea_orm_migration::{prelude::*};

#[derive(DeriveMigrationName)]
pub struct Migration;

#[async_trait::async_trait]
impl MigrationTrait for Migration {
    async fn up(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(NetworkLink::Table)
                    .add_column(
                        ColumnDef::new(NetworkLink::Weight)
                            .integer()
                            .not_null()
                            .default(1)
                    )
                    .to_owned()
            )
            .await
    }

    async fn down(&self, manager: &SchemaManager) -> Result<(), DbErr> {
        manager
            .alter_table(
                Table::alter()
                    .table(NetworkLink::Table)
                    .drop_column(NetworkLink::Weight)
                    .to_owned()
            )
            .await
    }
}

#[derive(DeriveIden)]
enum NetworkLink {
    Table,
    Weight,
}
