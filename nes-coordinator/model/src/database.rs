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

//! Opens and configures the SQLite-backed catalog store,
//! and exposes the connection and transaction types.

use anyhow::{Context, Result};
use migration::Migrator;
use sea_orm::DatabaseTransaction;
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DbBackend, DbErr, ExecResult, QueryResult,
    SqlxSqliteConnector, Statement, TransactionTrait,
};
use sea_orm_migration::MigratorTrait;
use sqlx::ConnectOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::path::PathBuf;
use std::str::FromStr;
use std::time::Duration;

// SQLite serializes writers, so a big pool is not useful.
const SQLITE_MIN_CONNECTIONS: u32 = 1;
const SQLITE_MAX_CONNECTIONS: u32 = 8;
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Where the catalog is stored.
#[derive(Debug)]
pub enum StateBackend {
    /// In-process and non-persistent: all state is lost when the process exits.
    /// For tests and short-lived coordinators only.
    Memory,
    /// Persistent catalog in the user's state directory, created if missing.
    Sqlite,
}

fn catalog_directory() -> Result<PathBuf> {
    let state_home = std::env::var_os("XDG_STATE_HOME")
        .map(PathBuf::from)
        .filter(|path| path.is_absolute());
    let state_home = match state_home {
        Some(path) => path,
        None => std::env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .context("opening the catalog requires an absolute XDG_STATE_HOME or HOME")?
            .join(".local/state"),
    };
    Ok(state_home.join("nebulastream"))
}

/// Pooled handle to the catalog.
/// Implements the connection trait so requests can run against it directly,
/// and exposes `begin` for explicit transactions.
#[derive(Clone, Debug)]
pub struct Database {
    conn: DatabaseConnection,
}

#[async_trait::async_trait]
impl ConnectionTrait for Database {
    fn get_database_backend(&self) -> DbBackend {
        self.conn.get_database_backend()
    }

    async fn execute(&self, stmt: Statement) -> Result<ExecResult, DbErr> {
        self.conn.execute(stmt).await
    }

    async fn execute_unprepared(&self, sql: &str) -> Result<ExecResult, DbErr> {
        self.conn.execute_unprepared(sql).await
    }

    async fn query_one(&self, stmt: Statement) -> Result<Option<QueryResult>, DbErr> {
        self.conn.query_one(stmt).await
    }

    async fn query_all(&self, stmt: Statement) -> Result<Vec<QueryResult>, DbErr> {
        self.conn.query_all(stmt).await
    }

    fn support_returning(&self) -> bool {
        self.conn.support_returning()
    }

    fn is_mock_connection(&self) -> bool {
        self.conn.is_mock_connection()
    }
}

impl Database {
    /// Connects to the catalog without bringing its schema up to date.
    pub async fn with(backend: StateBackend) -> Result<Self> {
        match backend {
            StateBackend::Memory => {
                let opts = SqliteConnectOptions::from_str("sqlite::memory:")?
                    .foreign_keys(true)
                    .pragma("recursive_triggers", "ON")
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .busy_timeout(SQLITE_BUSY_TIMEOUT);

                // NOTE: In-memory SQLite is per connection:
                // a second connection would see an empty, separate database.
                // The pool therefore holds exactly one connection and never closes it,
                // because a replacement would open a fresh, empty database and the catalog would be lost.
                let pool = SqlitePoolOptions::new()
                    .min_connections(SQLITE_MIN_CONNECTIONS)
                    .max_connections(SQLITE_MIN_CONNECTIONS)
                    .idle_timeout(None)
                    .max_lifetime(None)
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await?;

                let conn = SqlxSqliteConnector::from_sqlx_sqlite_pool(pool);
                Ok(Self { conn })
            }
            StateBackend::Sqlite => {
                let directory = catalog_directory()?;
                std::fs::create_dir_all(&directory).with_context(|| {
                    format!("failed to create catalog directory {}", directory.display())
                })?;
                let path = directory.join("coordinator.db");
                let opts = SqliteConnectOptions::new()
                    .filename(&path)
                    .create_if_missing(true)
                    .foreign_keys(true)
                    .pragma("recursive_triggers", "ON")
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .disable_statement_logging()
                    .busy_timeout(SQLITE_BUSY_TIMEOUT);

                let pool = SqlitePoolOptions::new()
                    .min_connections(SQLITE_MIN_CONNECTIONS)
                    .max_connections(SQLITE_MAX_CONNECTIONS)
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await
                    .with_context(|| format!("failed to open SQLite catalog {}", path.display()))?;

                let conn = SqlxSqliteConnector::from_sqlx_sqlite_pool(pool);
                Ok(Self { conn })
            }
        }
    }

    /// Connects to the catalog and brings its schema up to date.
    pub async fn open(backend: StateBackend) -> Result<Self> {
        let this = Self::with(backend)
            .await
            .context("failed to create database state")?;
        this.migrate()
            .await
            .context("failed to run database migrations")?;
        Ok(this)
    }

    /// An in-memory catalog with the schema applied.
    /// Panics on failure; for tests only.
    pub async fn for_test() -> Self {
        Self::open(StateBackend::Memory)
            .await
            .expect("failed to open the test database")
    }

    pub async fn migrate(&self) -> Result<()> {
        Ok(Migrator::up(&self.conn, None).await?)
    }

    /// Begins a transaction that holds the write lock from its start, also when it only reads.
    /// A deferred `BEGIN` acquires the write lock only on the first write,
    /// which fails with `SQLITE_BUSY_SNAPSHOT` (517) when another connection committed after this transaction first read.
    /// `BEGIN IMMEDIATE` acquires the lock upfront, so `busy_timeout` handles contention instead.
    pub async fn begin(&self) -> Result<DatabaseTransaction, DbErr> {
        // The ORM only issues a deferred `BEGIN`,
        // so close that empty transaction with `END` (an alias for COMMIT)
        // and re-open it as `BEGIN IMMEDIATE`.
        let txn = self.conn.begin().await?;
        txn.execute_unprepared("END; BEGIN IMMEDIATE").await?;
        Ok(txn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::{DbBackend, Statement};

    #[tokio::test]
    async fn migrating_a_catalog_with_fragments_preserves_the_plans() {
        let db = Database::with(StateBackend::Memory).await.unwrap();
        Migrator::up(&db.conn, Some(1)).await.unwrap();
        db.execute_unprepared(
            "INSERT INTO worker (host_addr, data_addr) VALUES ('worker:8080', 'worker:9090');
             INSERT INTO query (id, name, sql, global_plan) VALUES (1, 'Q', 'SELECT ...', x'');
             INSERT INTO query_fragment (query_id, host_addr, plan, num_operators, has_source)
                 VALUES (1, 'worker:8080', x'0102', 3, true);",
        )
        .await
        .unwrap();

        db.migrate().await.unwrap();

        let fragment = db
            .query_one(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT plan, num_operators FROM query_fragment WHERE query_id = 1",
            ))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fragment.try_get::<Vec<u8>>("", "plan").unwrap(), [1, 2]);
        assert_eq!(fragment.try_get::<i32>("", "num_operators").unwrap(), 3);
        assert!(
            db.query_one(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT name FROM pragma_table_info('query_fragment') WHERE name = 'has_source'",
            ))
            .await
            .unwrap()
            .is_none()
        );
    }

    #[tokio::test]
    async fn the_down_migration_removes_the_schema_and_the_up_migration_restores_it() {
        let db = Database::for_test().await;
        let objects = || async {
            db.query_all(Statement::from_string(
                DbBackend::Sqlite,
                "SELECT name FROM sqlite_master \
                 WHERE type IN ('table', 'trigger') AND name NOT LIKE 'sqlite_%' AND name != 'seaql_migrations'",
            ))
            .await
            .unwrap()
            .len()
        };
        let created = objects().await;
        assert!(created > 0);

        Migrator::down(&db.conn, None).await.unwrap();
        assert_eq!(objects().await, 0);

        db.migrate().await.unwrap();
        assert_eq!(objects().await, created);
    }
}
