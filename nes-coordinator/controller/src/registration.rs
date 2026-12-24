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

use crate::rpc::coordinator_rpc_service_server::{
    CoordinatorRpcService, CoordinatorRpcServiceServer,
};
use crate::rpc::{WorkerJoinReply, WorkerJoinRequest};
use model::Execute;
use model::database::Database;
use model::error::{CodedError, ErrorCode};
use model::worker::{self, JoinWorker, WorkerState};
use sea_orm::DbErr;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic::transport::server::TcpIncoming;
use tonic::{Request, Response, Status};
use tracing::error;

/// Joins bypass the SQL queue so they can commit while `SHOW VERSION` waits for worker replies.
struct RegistrationService {
    db: Database,
    intent_tx: watch::Sender<()>,
}

pub(super) async fn serve(
    listener: TcpListener,
    db: Database,
    intent_tx: watch::Sender<()>,
    shutdown: CancellationToken,
) {
    let incoming = match TcpIncoming::from_listener(listener, true, None) {
        Ok(incoming) => incoming,
        Err(error) => {
            error!(%error, "failed to start worker registration");
            return;
        }
    };
    let result = Server::builder()
        .add_service(CoordinatorRpcServiceServer::new(RegistrationService {
            db,
            intent_tx,
        }))
        .serve_with_incoming_shutdown(incoming, shutdown.cancelled())
        .await;
    match result {
        Err(error) => error!(%error, "worker registration failed"),
        // Tonic can return success when an accept error ends the incoming stream.
        Ok(()) if !shutdown.is_cancelled() => error!("worker registration stopped unexpectedly"),
        Ok(()) => {}
    }
}

#[tonic::async_trait]
impl CoordinatorRpcService for RegistrationService {
    async fn worker_join(
        &self,
        request: Request<WorkerJoinRequest>,
    ) -> Result<Response<WorkerJoinReply>, Status> {
        let join = validate(request.into_inner()).map_err(Status::invalid_argument)?;
        let worker = self
            .register(&join)
            .await
            .map_err(|error| registration_error(&error))?;

        if let WorkerState::Pending | WorkerState::Unreachable = worker.current_state {
            // If reconciliation has stopped, the next coordinator will read the committed row.
            let _ = self.intent_tx.send(());
        }
        Ok(Response::new(WorkerJoinReply {
            canonical_name: worker.name.into_string(),
        }))
    }
}

impl RegistrationService {
    async fn register(&self, join: &JoinWorker) -> anyhow::Result<worker::Model> {
        let txn = self.db.begin().await?;
        let worker = join.execute(&txn).await?;
        txn.commit().await?;
        Ok(worker)
    }
}

fn validate(request: WorkerJoinRequest) -> Result<JoinWorker, &'static str> {
    let name = request.name.try_into().map_err(|_| "invalid worker name")?;
    let host_addr = request
        .control_addr
        .parse()
        .map_err(|_| "invalid control_addr")?;
    let data_addr = request.data_addr.parse().map_err(|_| "invalid data_addr")?;
    if host_addr == data_addr {
        return Err("control_addr and data_addr must differ");
    }
    if request.max_operators.is_some_and(|limit| limit < 0) {
        return Err("max_operators cannot be negative");
    }
    if request.version.trim().is_empty() {
        return Err("version cannot be empty");
    }
    Ok(JoinWorker {
        name,
        host_addr,
        data_addr,
        max_operators: request.max_operators,
    })
}

fn registration_error(error: &anyhow::Error) -> Status {
    let code = error.downcast_ref::<CodedError>().map(|e| e.code);
    if code == Some(ErrorCode::WorkerAlreadyExists) {
        return Status::already_exists("worker name or address already in use");
    }
    error!(?error, "failed to register worker");
    if code == Some(ErrorCode::CatalogUnavailable)
        || matches!(
            error.downcast_ref::<DbErr>(),
            Some(DbErr::ConnectionAcquire(_) | DbErr::Conn(_) | DbErr::Exec(_) | DbErr::Query(_))
        )
    {
        Status::unavailable("catalog unavailable")
    } else {
        Status::internal("failed to register worker")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::worker::{DesiredWorkerState, DropWorker, GetWorker, GetWorkerVersion};
    use sea_orm::{ActiveModelTrait, ConnectionTrait, Set};
    use tonic::Code::{AlreadyExists, InvalidArgument, Unavailable};

    async fn setup() -> (RegistrationService, watch::Receiver<()>) {
        let db = Database::for_test().await;
        let (intent_tx, intent) = watch::channel(());
        (RegistrationService { db, intent_tx }, intent)
    }

    fn request(
        name: &str,
        control: &str,
        data: &str,
        limit: Option<i32>,
    ) -> Request<WorkerJoinRequest> {
        Request::new(WorkerJoinRequest {
            name: name.into(),
            control_addr: control.into(),
            data_addr: data.into(),
            max_operators: limit,
            version: "build 1".into(),
        })
    }

    async fn only_worker(db: &Database, query: GetWorker) -> worker::Model {
        let rows = query.execute(db).await.unwrap();
        let [worker]: [_; 1] = rows.try_into().unwrap();
        worker
    }

    #[tokio::test]
    async fn retries_preserve_state_and_skip_notifications_for_active_workers() {
        let (service, mut intent) = setup().await;
        let name = "Worker-1.example.org";
        let join = || {
            let req = request(name, "Worker-1.example:80", "worker-1.example:90", None);
            service.worker_join(req)
        };

        let (first, retry) = tokio::join!(join(), join());
        let reply = first.unwrap().into_inner();
        assert_eq!(reply.canonical_name, name);
        assert_eq!(retry.unwrap().into_inner(), reply);
        let worker = only_worker(&service.db, GetWorker::all()).await;
        assert_eq!(worker.name.as_str(), name);
        assert_eq!(
            worker.host_addr.as_ref().unwrap().to_string(),
            "worker-1.example:80"
        );
        assert_eq!(worker.data_addr.to_string(), "worker-1.example:90");
        assert_eq!(worker.current_state, WorkerState::Pending);
        assert_eq!(worker.desired_state, DesiredWorkerState::Active);
        assert_eq!(worker.max_operators, None);

        for (state, wake) in [
            (WorkerState::Pending, true),
            (WorkerState::Active, false),
            (WorkerState::Unreachable, true),
        ] {
            let mut row: worker::ActiveModel = worker.clone().into();
            row.current_state = Set(state);
            let before = row.update(&service.db).await.unwrap();
            intent.borrow_and_update();
            assert_eq!(join().await.unwrap().into_inner(), reply);
            assert_eq!(intent.has_changed().unwrap(), wake, "{state:?}");
            assert_eq!(
                GetWorker::all().execute(&service.db).await.unwrap(),
                [before]
            );
        }
        drop(intent);
        join().await.unwrap();
    }

    #[tokio::test]
    async fn equivalent_addresses_rejoin_with_the_same_capacity() {
        for limit in [None, Some(0), Some(i32::MAX)] {
            let (service, _intent) = setup().await;
            let name = "worker-2";
            let first = request(
                name,
                "Worker-1.Example.:65535",
                "[2001:0DB8::1]:9090",
                limit,
            );
            service.worker_join(first).await.unwrap();
            let retry = request(name, "worker-1.example.:65535", "[2001:db8::1]:9090", limit);
            let reply = service.worker_join(retry).await.unwrap().into_inner();
            assert_eq!(reply.canonical_name, name);
            let rows = GetWorker::all().execute(&service.db).await.unwrap();
            let [worker] = rows.as_slice() else {
                panic!("{rows:?}")
            };
            assert_eq!(worker.max_operators, limit);
            let free = worker.free_capacity(&service.db).await.unwrap();
            assert_eq!(free, limit.map(i64::from));
            assert_eq!(worker.current_state, WorkerState::Pending);
        }
    }

    #[tokio::test]
    async fn case_distinct_workers_are_independently_addressable() {
        let (service, _intent) = setup().await;
        for (name, host) in [("worker-1", "a"), ("Worker-1", "b"), ("WORKER-1", "c")] {
            let req = request(name, &format!("{host}:80"), &format!("{host}:90"), None);
            let reply = service.worker_join(req).await.unwrap().into_inner();
            assert_eq!(reply.canonical_name, name);
        }
        let db = &service.db;
        let name = "Worker-1".parse::<model::name::WorkerName>().unwrap();
        let query = GetWorker::all().with_name(name.clone());
        let worker = only_worker(db, query).await;
        assert_eq!(worker.data_addr.host(), "b");
        let version = GetWorkerVersion {
            name: Some(name.clone()),
        };
        assert_eq!(version.execute(db).await.unwrap(), [worker]);
        DropWorker::new(name).execute(db).await.unwrap().unwrap();
        let remaining = GetWorkerVersion::default().execute(db).await.unwrap();
        let keys: Vec<_> = remaining.iter().map(|row| row.name.as_str()).collect();
        assert_eq!(keys, ["WORKER-1", "worker-1"]);
    }

    #[tokio::test]
    async fn rejected_joins_neither_change_the_catalog_nor_notify() {
        let (service, mut intent) = setup().await;
        let initial = request("worker-1", "host:80", "host:90", None);
        let reply = service.worker_join(initial).await.unwrap();
        assert_eq!(reply.into_inner().canonical_name, "worker-1");
        assert!(intent.has_changed().unwrap());
        let before = GetWorker::all().execute(&service.db).await.unwrap();
        intent.borrow_and_update();

        for (name, control, data, limit, expected) in [
            ("", "host:80", "host:90", None, InvalidArgument),
            (r#""worker-1""#, "new:80", "new:90", None, InvalidArgument),
            (&"x".repeat(256), "new:80", "new:90", None, InvalidArgument),
            ("worker-1", "", "host:90", None, InvalidArgument),
            ("worker-1", "host:80", "", None, InvalidArgument),
            ("worker-1", "HOST:90", "host:90", None, InvalidArgument),
            ("worker-1", "host:80", "host:90", Some(-1), InvalidArgument),
            ("worker-1", "new:80", "host:90", None, AlreadyExists),
            ("worker-1", "host:80", "new:90", None, AlreadyExists),
            ("worker-1", "host:80", "host:90", Some(0), AlreadyExists),
            ("worker-2", "HOST:80", "new:90", None, AlreadyExists),
            ("worker-2", "new:80", "HOST:90", None, AlreadyExists),
        ] {
            let req = request(name, control, data, limit);
            let error = service.worker_join(req).await.unwrap_err();
            assert_eq!(error.code(), expected, "{name} {control} {data} {limit:?}");
        }
        for blank in ["", " \n"] {
            let mut req = request("worker-1", "host:80", "host:90", None);
            req.get_mut().version = blank.into();
            let error = service.worker_join(req).await.unwrap_err();
            assert_eq!(error.code(), InvalidArgument);
        }
        assert!(!intent.has_changed().unwrap());
        assert_eq!(GetWorker::all().execute(&service.db).await.unwrap(), before);
    }

    #[tokio::test]
    async fn failed_peer_cleanup_rolls_back_registration() {
        let (service, intent) = setup().await;
        let db = &service.db;
        db.execute_unprepared(
            "INSERT INTO worker (name, data_addr, current_state, desired_state)
             VALUES ('WORKER-1', 'old:90', 'Removed', 'Removed');
             DROP TABLE network_link",
        )
        .await
        .unwrap();
        let before = GetWorker::all().execute(db).await.unwrap();
        let req = request("WORKER-1", "host:80", "host:90", Some(0));
        let error = service.worker_join(req).await.unwrap_err();
        assert_eq!(error.code(), Unavailable);
        assert!(!error.message().contains("network_link"));
        assert!(!intent.has_changed().unwrap());
        assert_eq!(GetWorker::all().execute(db).await.unwrap(), before);
    }
}
