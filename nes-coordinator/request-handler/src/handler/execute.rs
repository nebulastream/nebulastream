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
use model::error::ErrorCode::InvalidConfigParameter;
use model::error::{CodedError, ErrorCode};
use model::statement::{ParsedStatement, StatementResult};
use model::{Execute, coded_bail};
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

    async fn apply(
        &self,
        statement: ParsedStatement,
        txn: DatabaseTransaction,
    ) -> Result<StatementResult> {
        if let ParsedStatement::CreateWorker(worker) = &statement {
            let name = &worker.name;
            match (&self.launcher, &worker.host_addr) {
                (Some(launcher), None) => launcher.validate_config(&worker.config)?,
                (Some(_), Some(_)) => coded_bail!(
                    InvalidConfigParameter,
                    "omit HOST for worker {name} in embedded mode"
                ),
                (None, None) => coded_bail!(
                    InvalidConfigParameter,
                    "worker {name} requires HOST in remote mode"
                ),
                (None, Some(_)) if !worker.config.is_null() && worker.config != json!({}) => {
                    coded_bail!(
                        InvalidConfigParameter,
                        "the remote worker {name} takes its options when it is started, not from CREATE WORKER"
                    )
                }
                (None, Some(_)) => {}
            }
        }
        match statement {
            // The transaction holds the write lock, so it ends before the handler calls the workers.
            // The handler serves no other request until every worker has replied or timed out.
            ParsedStatement::GetWorkerVersion(req) => {
                let workers = req.execute(&txn).await?;
                txn.commit()
                    .await
                    .map_err(|e| CodedError::new(ErrorCode::CatalogWriteRejected, e))?;
                let versions =
                    controller::get_worker_versions(workers, self.launcher.as_deref()).await;
                Ok(StatementResult::WorkerVersions(versions))
            }
            // Planning an EXPLAIN creates anonymous sources and sinks without an owning query, so the handler rolls its transaction back.
            ParsedStatement::ExplainQuery { explanation } => {
                txn.rollback()
                    .await
                    .map_err(|e| CodedError::new(ErrorCode::CatalogUnavailable, e))?;
                Ok(StatementResult::ExplainedQuery(explanation))
            }
            statement => {
                let result = statement.execute_on(&txn).await?;
                txn.commit()
                    .await
                    .map_err(|e| CodedError::new(ErrorCode::CatalogWriteRejected, e))?;
                Ok(result)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::database::Database;
    use model::query::{CreateQueryWithRefs, setup_refs};
    use model::sink;
    use sea_orm::EntityTrait;
    use test_strategy::proptest;
    use tokio::sync::watch;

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
