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

use super::RequestHandler;
use anyhow::{Context, Result};
use model::coded_bail;
use model::error::ErrorCode::InvalidConfigParameter;
use model::error::{CodedError, ErrorCode};
use model::statement::{ParsedStatement, StatementResult};
use model::worker::CreateWorker;
use sea_orm::DatabaseTransaction;
use serde_json::json;

/// The implementation is outside this crate so the coordinator has no SQL parser or optimizer dependency.
pub trait SqlPlanner: Send + Sync {
    /// The planner can read the catalog and stage inline rows (anonymous sources and sinks) in `txn`.
    /// It returns `txn`, so the caller commits or rolls back those rows together with the statement.
    /// It may block, so the caller runs it on a blocking thread.
    fn plan(
        &self,
        txn: DatabaseTransaction,
        sql: &str,
    ) -> Result<(ParsedStatement, DatabaseTransaction)>;
}

impl RequestHandler {
    // The simulator marks blocking calls as deprecated.
    // The simulation harness passes no planner, so this function returns before the blocking call.
    #[allow(deprecated)]
    pub(super) async fn execute_sql(&self, sql: String) -> Result<StatementResult> {
        let planner = self.planner.clone().context("no SQL planner configured")?;
        let txn = self.begin().await?;
        let (statement, txn) =
            tokio::task::spawn_blocking(move || planner.plan(txn, &sql)).await??;
        self.apply(statement, txn).await
    }

    pub(super) async fn execute(&self, statement: ParsedStatement) -> Result<StatementResult> {
        self.apply(statement, self.begin().await?).await
    }

    async fn begin(&self) -> Result<DatabaseTransaction> {
        self.db
            .begin()
            .await
            .map_err(|e| CodedError::new(ErrorCode::CatalogUnavailable, e).into())
    }

    async fn create_worker(
        &self,
        worker: &CreateWorker,
        txn: &DatabaseTransaction,
    ) -> Result<model::worker::Model> {
        let name = &worker.name;
        let version = match (&self.launcher, &worker.host_addr) {
            (Some(launcher), None) => {
                launcher.validate_config(&worker.config)?;
                Some(launcher.version())
            }
            (Some(_), Some(_)) => coded_bail!(
                InvalidConfigParameter,
                "omit HOST for worker {name} in embedded mode"
            ),
            (None, None) => coded_bail!(
                InvalidConfigParameter,
                "worker {name} requires HOST in remote mode"
            ),
            (None, Some(_)) if worker.config.is_null() || worker.config == json!({}) => None,
            (None, Some(_)) => coded_bail!(
                InvalidConfigParameter,
                "the remote worker {name} takes its options when it is started, not from CREATE WORKER"
            ),
        };
        worker.execute_with_version(txn, version).await
    }

    async fn apply(
        &self,
        statement: ParsedStatement,
        txn: DatabaseTransaction,
    ) -> Result<StatementResult> {
        let result = match statement {
            ParsedStatement::CreateWorker(worker) => {
                StatementResult::CreatedWorker(self.create_worker(&worker, &txn).await?)
            }
            // Planning an EXPLAIN creates anonymous sources and sinks without an owning query, so the handler rolls its transaction back.
            ParsedStatement::ExplainQuery { explanation } => {
                txn.rollback()
                    .await
                    .map_err(|e| CodedError::new(ErrorCode::CatalogUnavailable, e))?;
                return Ok(StatementResult::ExplainedQuery(explanation));
            }
            statement => statement.execute_on(&txn).await?,
        };
        txn.commit()
            .await
            .map_err(|e| CodedError::new(ErrorCode::CatalogWriteRejected, e))?;
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::Execute;
    use model::database::Database;
    use model::query::{CreateQueryWithRefs, setup_refs};
    use model::request::Request;
    use model::sink;
    use model::statement::Statement;
    use model::worker::endpoint::NetworkAddr;
    use model::worker::{
        self, GetWorker, GetWorkerVersion, JoinWorker, WorkerState, WorkerVersion,
    };
    use sea_orm::{ActiveModelTrait, EntityTrait, Set};
    use std::io::ErrorKind;
    use std::net::TcpListener;
    use test_strategy::proptest;
    use tokio::sync::{mpsc, watch};

    #[tokio::test]
    async fn show_version_never_contacts_an_unreachable_worker() -> Result<()> {
        let db = Database::for_test().await;
        // A version RPC would leave a connection in the listener's queue even after the client timed out.
        let listener = TcpListener::bind("127.0.0.1:0")?;
        listener.set_nonblocking(true)?;
        let control = listener.local_addr()?;
        let join = JoinWorker {
            name: "Worker-1".parse()?,
            host_addr: NetworkAddr::new(control.ip().to_string(), control.port())?,
            data_addr: NetworkAddr::new("worker-1", 9090)?,
            max_operators: None,
            version: "build 1".into(),
        };
        let mut row: worker::ActiveModel = join.execute(&db).await?.into();
        row.current_state = Set(WorkerState::Unreachable);
        let unreachable = row.update(&db).await?;

        let (sender, receiver) = mpsc::channel(2);
        let (intent_tx, _intent_rx) = watch::channel(());
        let (_state_tx, state_rx) = watch::channel(());
        let handler = RequestHandler::new(receiver, db, intent_tx, state_rx, None, None);
        let show_version = ParsedStatement::GetWorkerVersion(GetWorkerVersion::default());
        let (versions, first) = Request::new(Statement::Parsed(show_version));
        let show_workers = ParsedStatement::GetWorker(GetWorker::all());
        let (workers, second) = Request::new(Statement::Parsed(show_workers));
        sender.try_send(first)?;
        sender.try_send(second)?;
        drop(sender);
        handler.run().await;

        assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        let StatementResult::WorkerVersions(rows) = versions.await?? else {
            panic!("expected SHOW VERSION");
        };
        assert_eq!(
            rows,
            [WorkerVersion {
                worker: join.name,
                version: join.version
            }]
        );
        let StatementResult::Workers(rows) = workers.await?? else {
            panic!("expected SHOW WORKERS");
        };
        assert_eq!(rows, [unreachable]);
        Ok(())
    }

    #[proptest(async = "tokio", cases = 1)]
    async fn explain_rolls_back(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        // Planning an EXPLAIN of a query with anonymous sources and sinks creates them in the transaction.
        let txn = db.begin().await.unwrap();
        setup_refs(&txn, &mut req).await;

        let (_, receiver) = tokio::sync::mpsc::channel(1);
        let (intent_tx, _) = watch::channel(());
        let (_, state_rx) = watch::channel(());
        let handler = RequestHandler::new(receiver, db.clone(), intent_tx, state_rx, None, None);
        let explanation = String::new();
        let explain = ParsedStatement::ExplainQuery { explanation };
        let explained = handler.apply(explain, txn).await.unwrap();

        assert!(matches!(explained, StatementResult::ExplainedQuery(_)));
        assert!(sink::Entity::find().all(&db).await.unwrap().is_empty());
    }
}
