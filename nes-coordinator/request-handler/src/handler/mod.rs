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

//! This file contains the request handler's loop and its side effects: the channels, the catalog reads, and the reply sends.

mod execute;
mod parking;

pub use execute::SqlPlanner;

use chrono::Utc;
use controller::worker_client::in_process::EmbeddedWorkerLauncher;
use model::Execute;
use model::database::Database;
use model::error::{CodedError, ErrorCode};
use model::identifier::QueryId;
use model::query::GetQuery;
use model::request::Request;
use model::statement::{Statement, StatementResult, Until, Wait, Watched};
use model::worker;
use parking::{Condition, Observation, ParkedReplies};
use sea_orm::{ColumnTrait, EntityTrait, QueryFilter};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{oneshot, watch};
use tokio::time::{Instant, sleep_until};
use tracing::{debug, info};

/// The same value as the controller's poll interval.
const POLL_INTERVAL: Duration = Duration::from_secs(5);

/// A send fails only when the client stopped waiting, so the handler ignores the failure.
type ReplyTo = oneshot::Sender<anyhow::Result<StatementResult>>;

/// Runs each request against the catalog and replies to it.
pub(super) struct RequestHandler {
    receiver: async_channel::Receiver<Request>,
    db: Database,
    intent_tx: watch::Sender<()>,
    state_rx: watch::Receiver<()>,
    planner: Option<Arc<dyn SqlPlanner>>,
    launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    parked: ParkedReplies<ReplyTo>,
}

impl RequestHandler {
    /// Panics after a successful statement when no receiver of `intent_tx` is left.
    pub fn new(
        receiver: async_channel::Receiver<Request>,
        db: Database,
        intent_tx: watch::Sender<()>,
        state_rx: watch::Receiver<()>,
        planner: Option<Arc<dyn SqlPlanner>>,
        launcher: Option<Arc<dyn EmbeddedWorkerLauncher>>,
    ) -> Self {
        Self {
            receiver,
            db,
            intent_tx,
            state_rx,
            planner,
            launcher,
            parked: ParkedReplies::default(),
        }
    }

    pub async fn run(mut self) {
        info!("starting");
        loop {
            // The timer fires after one poll interval without an event, also when no deadline is due,
            // so the loop checks the parked replies after a catalog change without a notification.
            let poll = Instant::now() + POLL_INTERVAL;
            let next_deadline = self.parked.next_deadline().unwrap_or(poll).min(poll);
            tokio::select! {
                recv_result = self.receiver.recv() => {
                    let Ok(request) = recv_result else { break };
                    self.handle(request).await;
                },
                Ok(()) = self.state_rx.changed() => self.try_release().await,
                () = sleep_until(next_deadline) => self.try_release().await,
            }
        }
        info!("all clients have been dropped, shutting down...");
    }

    async fn handle(&mut self, request: Request) {
        debug!("received: {request:?}");
        let result = match request.statement {
            Statement::Watch(read, wait) => return self.watch(read, wait, request.reply_to).await,
            Statement::Sql(sql) => self.execute_sql(sql).await,
            Statement::Parsed(statement) => self.execute(statement).await,
        };
        let succeeded = result.is_ok();
        let _ = request.reply_to.send(result);
        // A failed statement leaves the catalog unchanged, so the controller has nothing to reconcile.
        if succeeded {
            // The controller holds the receiver while it runs, and the coordinator stops this handler when the controller returns.
            self.intent_tx
                .send(())
                .expect("intent channel should live as long as the request handler");
            // A statement can end a parked wait without any controller write,
            // for example a dropped worker, because its trigger fails its fragments.
            self.try_release().await;
        }
    }

    async fn watch(&mut self, mut read: GetQuery, wait: Wait, reply_to: ReplyTo) {
        let submitted_at = Utc::now();
        // The reply rows come from the release check, so this read needs only the ids.
        read.with_fragments = false;
        let ids: Vec<_> = match read.execute(&self.db).await {
            Ok(rows) if !rows.is_empty() => rows.into_iter().map(|row| row.query.id).collect(),
            result => {
                let nothing = Watched {
                    rows: Vec::new(),
                    expired: false,
                };
                let _ = reply_to.send(result.map(|_| StatementResult::Watched(nothing)));
                return;
            }
        };
        // A timeout too large for the clock has no deadline, so the watch waits until its condition holds.
        let deadline = wait.timeout.and_then(|t| Instant::now().checked_add(t));
        let condition = match wait.until {
            Until::Running => Condition::Running,
            Until::Terminated => Condition::Terminated,
            Until::Fresh => Condition::FreshSince(submitted_at),
        };
        self.parked.park(ids, condition, deadline, reply_to);
        // The condition can already hold at submission, for example for a watch on terminated queries.
        self.try_release().await;
    }

    async fn try_release(&mut self) {
        self.parked.discard(ReplyTo::is_closed);
        let ids = self.parked.query_ids();
        // Without this check, every controller notification would cost a catalog read.
        if ids.is_empty() {
            return;
        }
        match self.observe(ids).await {
            Ok(observation) => {
                for (reply_to, watched) in self.parked.release(&observation) {
                    debug!("released: {watched:?}");
                    let _ = reply_to.send(Ok(StatementResult::Watched(watched)));
                }
            }
            // Without the read, the handler cannot check any condition, so it sends only the expired replies, with the read error.
            Err(e) => {
                debug!("catalog read failed, only expired replies are released: {e:#}");
                let unavailable = CodedError::new(ErrorCode::CatalogUnavailable, format!("{e:#}"));
                for reply_to in self.parked.take_expired(Instant::now()) {
                    let _ = reply_to.send(Err(unavailable.clone().into()));
                }
            }
        }
    }

    async fn observe(&self, ids: Vec<QueryId>) -> anyhow::Result<Observation> {
        let rows = GetQuery::all()
            .with_ids(ids)
            .with_fragments()
            .execute(&self.db)
            .await?;
        // Many fragments share a host, and every listed host is one SQL parameter.
        let hosts: HashSet<_> = rows
            .iter()
            .flat_map(|row| &row.fragments)
            .map(|f| f.host_addr.clone())
            .collect();
        let workers = worker::Entity::find()
            .filter(worker::Column::HostAddr.is_in(hosts))
            .all(&self.db)
            .await?;
        Ok(Observation {
            at: Instant::now(),
            queries: rows.into_iter().map(|row| (row.query.id, row)).collect(),
            worker_states: workers
                .into_iter()
                .map(|w| (w.host_addr, w.current_state))
                .collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::query::{CreateQueryWithRefs, setup_refs};
    use model::statement::ParsedStatement;
    use sea_orm::ConnectionTrait;
    use test_strategy::proptest;

    #[proptest(async = "tokio", cases = 1)]
    async fn incomplete_placement_fails_only_its_request(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        setup_refs(&db, &mut req).await;
        req.query.fragments.clear();
        let (_, receiver) = async_channel::bounded(1);
        let (intent_tx, _intent_rx) = watch::channel(());
        let (_, state_rx) = watch::channel(());
        let mut handler = RequestHandler::new(receiver, db, intent_tx, state_rx, None, None);

        let create = ParsedStatement::CreateQuery(req.query);
        let (reply, request) = Request::new(Statement::Parsed(create));
        handler.handle(request).await;
        let error = reply.await.unwrap().unwrap_err();
        let code = error.downcast_ref::<CodedError>().map(|coded| coded.code);
        assert_eq!(code, Some(ErrorCode::PlacementFailure));

        let read = ParsedStatement::GetQuery(GetQuery::all());
        let (reply, request) = Request::new(Statement::Parsed(read));
        handler.handle(request).await;
        let result = reply.await.unwrap().unwrap();
        assert!(matches!(result, StatementResult::Queries(rows) if rows.is_empty()));
    }

    #[proptest(async = "tokio", cases = 1)]
    async fn read_failure(mut req: CreateQueryWithRefs) {
        let db = Database::for_test().await;
        let txn = db.begin().await.unwrap();
        setup_refs(&txn, &mut req).await;
        let id = req.query.execute(&txn).await.unwrap().query.id;
        txn.commit().await.unwrap();
        // Only the release check reads the worker table, so the handler parks both watches before the read fails.
        db.execute_unprepared("ALTER TABLE worker RENAME TO worker_gone")
            .await
            .unwrap();
        let (_, receiver) = async_channel::bounded(1);
        let (intent_tx, _) = watch::channel(());
        let (_, state_rx) = watch::channel(());
        let mut handler = RequestHandler::new(receiver, db, intent_tx, state_rx, None, None);
        let read = GetQuery::all().with_id(id);
        let (unbounded_to, mut unbounded) = oneshot::channel();
        let forever = Wait {
            until: Until::Terminated,
            timeout: Some(Duration::MAX),
        };
        handler.watch(read.clone(), forever, unbounded_to).await;

        let (reply_to, reply) = oneshot::channel();
        let wait = Wait {
            until: Until::Terminated,
            timeout: Some(Duration::ZERO),
        };
        handler.watch(read, wait, reply_to).await;

        let error = reply.await.unwrap().unwrap_err();
        let code = error.downcast_ref::<CodedError>().map(|coded| coded.code);
        assert_eq!(code, Some(ErrorCode::CatalogUnavailable));
        assert!(unbounded.try_recv().is_err());
    }
}
