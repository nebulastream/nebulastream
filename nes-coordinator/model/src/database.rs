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

use anyhow::{Context, Result, bail};
use migration::Migrator;
use sea_orm::{
    ConnectionTrait, DatabaseConnection, DatabaseTransaction, DbBackend, DbErr, ExecResult,
    QueryResult, SqlxSqliteConnector, Statement, TransactionTrait,
};
use sea_orm_migration::MigratorTrait;
use sqlx::ConnectOptions;
use sqlx::sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous};
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process;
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

/// Takes an exclusive lock on the catalog in `directory`, so that a second process fails at startup.
/// The controller keeps part of its state only in memory, so two processes on one catalog would run two controllers.
/// The kernel releases the lock when the process exits, also after a crash, so no stale lock remains.
fn lock_catalog(directory: &Path) -> Result<File> {
    let path = directory.join("coordinator.db.lock");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("failed to open the catalog lock {}", path.display()))?;
    match file.try_lock() {
        Ok(()) => {}
        Err(TryLockError::WouldBlock) => {
            // The holder writes its PID after it has taken the lock, so the file can still be empty here.
            let mut holder = String::new();
            let holder = match file.read_to_string(&mut holder) {
                Ok(_) if !holder.trim().is_empty() => format!(" (PID {})", holder.trim()),
                _ => String::new(),
            };
            bail!(
                "the catalog in {} is in use by another process{holder}. \
                 Stop that process, or set XDG_STATE_HOME to another directory",
                directory.display()
            );
        }
        Err(TryLockError::Error(error)) => {
            return Err(error)
                .with_context(|| format!("failed to lock the catalog {}", path.display()));
        }
    }
    file.set_len(0)
        .and_then(|()| write!(file, "{}", process::id()))
        .with_context(|| format!("failed to write the catalog lock {}", path.display()))?;
    Ok(file)
}

/// Pooled handle to the catalog.
#[derive(Clone, Debug)]
pub struct Database {
    conn: DatabaseConnection,
    /// Held until the last clone is dropped. An in-memory catalog has none.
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
    /// Opens the catalog, updates its schema and retires embedded workers from the previous process.
    pub async fn open(backend: StateBackend) -> Result<Self> {
        let (pool, lock) = match backend {
            StateBackend::Memory => {
                let opts = SqliteConnectOptions::from_str("sqlite::memory:")?
                    .foreign_keys(true)
                    .pragma("recursive_triggers", "ON")
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal)
                    .busy_timeout(SQLITE_BUSY_TIMEOUT);

                // NOTE: Each connection to in-memory SQLite opens a separate, empty database,
                // so the pool holds exactly one connection and never closes it.
                let pool = SqlitePoolOptions::new()
                    .min_connections(SQLITE_MIN_CONNECTIONS)
                    .max_connections(SQLITE_MIN_CONNECTIONS)
                    .idle_timeout(None)
                    .max_lifetime(None)
                    .test_before_acquire(false)
                    .connect_with(opts)
                    .await?;
                (pool, None)
            }
            StateBackend::Sqlite => {
                let directory = catalog_dir()?;
                std::fs::create_dir_all(&directory).with_context(|| {
                    format!("failed to create catalog directory {}", directory.display())
                })?;
                let lock = lock_catalog(&directory)?;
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
                (pool, Some(Arc::new(lock)))
            }
        };
        let conn = SqlxSqliteConnector::from_sqlx_sqlite_pool(pool);
        Migrator::up(&conn, None)
            .await
            .context("failed to run database migrations")?;
        if let StateBackend::Sqlite = backend {
            crate::worker::Entity::remove_embedded(&conn)
                .await
                .context("failed to remove embedded workers from the previous process")?;
        }
        Ok(Self { conn, _lock: lock })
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
    fn second_lock_on_a_catalog_fails_until_the_first_is_released() {
        let directory = std::env::temp_dir().join(format!("nes-catalog-lock-{}", process::id()));
        std::fs::create_dir_all(&directory).unwrap();

        let first = lock_catalog(&directory).unwrap();
        let error = lock_catalog(&directory).unwrap_err().to_string();
        assert!(
            error.contains(&format!("(PID {})", process::id())),
            "{error}"
        );

        drop(first);
        lock_catalog(&directory).unwrap();
        std::fs::remove_dir_all(&directory).unwrap();
    }
}
