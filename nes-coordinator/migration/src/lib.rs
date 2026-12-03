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

//! The catalog's migration runner.
//! It lists the schema migrations in their order of application.

// madsim's facade of tokio (Cargo.toml: madsim-tokio): tokio itself, or madsim's simulation under --cfg madsim. Named
// tokio here, as a rename in Cargo.toml would: a dependency called tokio would collide with the real tokio of other
// workspace crates in Bazel's crate_universe.
extern crate madsim_tokio as tokio;

use sea_orm_migration::prelude::*;

mod m20260204_185834_init;

/// Runs when the coordinator opens the catalog, to create the schema and its triggers.
#[derive(Debug)]
pub struct Migrator;

/// Runs at the top of an `up`, so a migration is never applied on top of a leftover schema.
macro_rules! ensure_no_tables {
    ($manager:expr, $( $table:ident ),+) => {
        $(
            if $manager.has_table($table::Table.to_string()).await? {
                return Err(DbErr::Migration(format!(
                    "Table `{}` already exists",
                    $table::Table.to_string()
                )));
            }
        )+
    };
}

/// Drop the listed tables with `IF EXISTS ... CASCADE`.
/// NOTE: SQLite has no `CASCADE` clause (the builder omits it) and enforces foreign keys,
/// so the caller must list children before parents and drop triggers first.
macro_rules! drop_tables {
    ($manager:expr, $( $table:ident ),+) => {
        $(
            $manager
                .drop_table(
                    sea_orm_migration::prelude::Table::drop()
                        .table($table::Table)
                        .if_exists()
                        .cascade()
                        .to_owned(),
                )
                .await?;
        )+
    };
}

pub(crate) use {drop_tables, ensure_no_tables};

#[async_trait::async_trait]
impl MigratorTrait for Migrator {
    fn migrations() -> Vec<Box<dyn MigrationTrait>> {
        vec![Box::new(m20260204_185834_init::Migration)]
    }
}
