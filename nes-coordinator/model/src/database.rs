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

//! Opens and configures the SQLite-backed catalog store.

use crate::query::query_fragment::{self, QueryFragmentState};
use crate::{ml_model, query, sink, source, worker};
use anyhow::{Context, Result, bail};
use migration::Migrator;
use sea_orm::{
    ColumnTrait, ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr,
    EntityTrait, ExecResult, QueryFilter, QueryResult, SqlxSqliteConnector, Statement,
    TransactionTrait,
};
use sea_orm_migration::MigratorTrait;
use sqlx::ConnectOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::fs::{File, TryLockError};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

// SQLite serializes writers, so a big pool is not useful.
const SQLITE_MIN_CONNECTIONS: u32 = 1;
const SQLITE_MAX_CONNECTIONS: u32 = 8;
const SQLITE_BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// Where the catalog is stored.
#[derive(Debug)]
pub enum StateBackend {
    /// The catalog does not outlive the process, so it is only for tests and short-lived coordinators.
    Memory,
    /// Persistent catalog in the user's state directory, created if missing.
    Sqlite,
}

fn catalog_dir() -> Result<PathBuf> {
    let state_home = match std::env::var_os("XDG_STATE_HOME").map(PathBuf::from) {
        Some(path) if path.is_absolute() => path,
        _ => std::env::var_os("HOME")
            .map(PathBuf::from)
            .filter(|path| path.is_absolute())
            .context("opening the catalog requires an absolute XDG_STATE_HOME or HOME")?
            .join(".local/state"),
    };
    Ok(state_home.join("nebulastream"))
}

/// Two controllers on one catalog would each act on their own view of the workers.
/// The kernel releases the lock even if the coordinator crashes.
fn lock_catalog(directory: &Path) -> Result<File> {
    let path = directory.join("coordinator.db.lock");
    let file = File::options()
        .read(true)
        .append(true)
        .create(true)
        .open(&path)
        .with_context(|| format!("failed to open the catalog lock {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => bail!(
            "the catalog in {} is in use by another process. \
             Stop the other coordinator or set XDG_STATE_HOME to another directory",
            directory.display()
        ),
        Err(TryLockError::Error(error)) => {
            Err(error).with_context(|| format!("failed to lock the catalog {}", path.display()))
        }
    }
}

/// Pooled handle to the catalog.
#[derive(Clone, Debug)]
pub struct Database {
    conn: DatabaseConnection,
    /// A persistent catalog stays locked until the last handle drops.
    _lock: Option<Arc<File>>,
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
    /// Connects to the catalog and brings its schema up to date.
    pub async fn open(backend: StateBackend) -> Result<Self> {
        let mut lock = None;
        let pool = match backend {
            StateBackend::Memory => {
                let opts = SqliteConnectOptions::from_str("sqlite::memory:")?
                    .foreign_keys(true)
                    .pragma("recursive_triggers", "ON")
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .busy_timeout(SQLITE_BUSY_TIMEOUT);

                // NOTE: Each connection to in-memory SQLite opens a separate, empty database,
                // so the pool holds exactly one connection and never closes it.
                SqlitePoolOptions::new()
                    .min_connections(SQLITE_MIN_CONNECTIONS)
                    .max_connections(SQLITE_MIN_CONNECTIONS)
                    .idle_timeout(None)
                    .max_lifetime(None)
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await?
            }
            StateBackend::Sqlite => {
                let directory = catalog_dir()?;
                std::fs::create_dir_all(&directory).with_context(|| {
                    format!("failed to create catalog directory {}", directory.display())
                })?;
                lock = Some(Arc::new(lock_catalog(&directory)?));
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

                SqlitePoolOptions::new()
                    .min_connections(SQLITE_MIN_CONNECTIONS)
                    .max_connections(SQLITE_MAX_CONNECTIONS)
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await
                    .with_context(|| format!("failed to open SQLite catalog {}", path.display()))?
            }
        };
        let conn = SqlxSqliteConnector::from_sqlx_sqlite_pool(pool);
        Migrator::up(&conn, None)
            .await
            .context("failed to run database migrations")?;
        Ok(Self { conn, _lock: lock })
    }

    /// Clear the shared catalog while holding the same lock as the remote coordinator.
    pub async fn reset() -> Result<()> {
        let db = Self::open(StateBackend::Sqlite).await?;
        let txn = db.begin().await?;
        // A failed query can still have running fragments on other workers.
        if let Some(fragment) = query_fragment::Entity::find()
            .filter(query_fragment::Column::CurrentState.is_not_in(QueryFragmentState::TERMINAL))
            .one(&txn)
            .await?
        {
            bail!(
                "cannot reset the catalog while query {} has unfinished fragments",
                fragment.query_id
            );
        }
        // Keep the ID sequences because remote workers can still report old fragment IDs.
        query::Entity::delete_many().exec(&txn).await?;
        source::physical::Entity::delete_many().exec(&txn).await?;
        source::logical::Entity::delete_many().exec(&txn).await?;
        sink::Entity::delete_many().exec(&txn).await?;
        worker::network_link::Entity::delete_many()
            .exec(&txn)
            .await?;
        worker::Entity::delete_many().exec(&txn).await?;
        ml_model::Entity::delete_many().exec(&txn).await?;
        txn.commit().await?;
        Ok(())
    }

    /// Opens an in-memory catalog with the schema applied, and panics on failure.
    pub async fn for_test() -> Self {
        Self::open(StateBackend::Memory)
            .await
            .expect("failed to open the test database")
    }

    /// Begins a transaction that holds the write lock from its start, also when it only reads.
    /// A deferred `BEGIN` acquires the write lock only on the first write,
    /// which fails with `SQLITE_BUSY_SNAPSHOT` (517) when another connection committed after this transaction first read.
    /// `BEGIN IMMEDIATE` acquires the lock upfront, so `busy_timeout` handles contention instead.
    pub async fn begin(&self) -> Result<DatabaseTransaction, DbErr> {
        // The ORM only issues a deferred `BEGIN`, so `END` (COMMIT) closes that empty transaction and `BEGIN IMMEDIATE` reopens it.
        let txn = self.conn.begin().await?;
        txn.execute_unprepared("END; BEGIN IMMEDIATE").await?;
        Ok(txn)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn migration_down_then_up() {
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

        Migrator::up(&db.conn, None).await.unwrap();
        assert_eq!(objects().await, created);
    }

    #[test]
    fn exclusive_catalog_lock() {
        let directory =
            std::env::temp_dir().join(format!("nes-catalog-lock-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();

        let first = lock_catalog(&directory).unwrap();
        let error = lock_catalog(&directory).unwrap_err().to_string();
        assert!(error.contains("in use by another process"), "{error}");

        drop(first);
        lock_catalog(&directory).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
    }
}
