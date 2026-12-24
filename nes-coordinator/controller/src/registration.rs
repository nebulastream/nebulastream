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

/// A join can commit and wake reconciliation without waiting for queued SQL statements.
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
        version: request.version,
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
        version: &str,
    ) -> Request<WorkerJoinRequest> {
        Request::new(WorkerJoinRequest {
            name: name.into(),
            control_addr: control.into(),
            data_addr: data.into(),
            max_operators: limit,
            version: version.into(),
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
        let join = |version: &str| {
            let req = request(
                name,
                "Worker-1.example:80",
                "worker-1.example:90",
                None,
                version,
            );
            service.worker_join(req)
        };

        let (first, retry) = tokio::join!(join("build 1"), join("build 1"));
        let reply = first.unwrap().into_inner();
        assert_eq!(reply.canonical_name, name);
        assert_eq!(retry.unwrap().into_inner(), reply);
        let worker = only_worker(&service.db, GetWorker::all()).await;
        assert_eq!(worker.name.as_str(), name);
        assert_eq!(worker.version.as_deref(), Some("build 1"));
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
            let mut expected = row.update(&service.db).await.unwrap();
            for version in ["build 1", "build 2", "build 2"] {
                intent.borrow_and_update();
                assert_eq!(join(version).await.unwrap().into_inner(), reply);
                assert_eq!(intent.has_changed().unwrap(), wake, "{state:?}");
                expected.version = Some(version.into());
                let rows = GetWorker::all().execute(&service.db).await.unwrap();
                assert_eq!(rows, std::slice::from_ref(&expected));
            }
        }
        drop(intent);
        join("build 2").await.unwrap();
    }

    #[tokio::test]
    async fn equivalent_addresses_rejoin_with_the_same_capacity() {
        for limit in [None, Some(0), Some(i32::MAX)] {
            let (service, _intent) = setup().await;
            let name = "worker-2";
            let join = |control: &str, data: &str, version: &str| {
                service.worker_join(request(name, control, data, limit, version))
            };
            join("Worker-1.Example.:65535", "[2001:0DB8::1]:9090", "build 1")
                .await
                .unwrap();
            let reply = join("worker-1.example.:65535", "[2001:db8::1]:9090", "build 2\n")
                .await
                .unwrap()
                .into_inner();
            assert_eq!(reply.canonical_name, name);
            let worker = only_worker(&service.db, GetWorker::all()).await;
            assert_eq!(worker.max_operators, limit);
            assert_eq!(worker.version.as_deref(), Some("build 2\n"));
            let free = worker.free_capacity(&service.db).await.unwrap();
            assert_eq!(free, limit.map(i64::from));
            assert_eq!(worker.current_state, WorkerState::Pending);
        }
    }

    #[tokio::test]
    async fn case_distinct_workers_are_independently_addressable() {
        let (service, _intent) = setup().await;
        for (name, host) in [("worker-1", "a"), ("Worker-1", "b"), ("WORKER-1", "c")] {
            let control = format!("{host}:80");
            let data = format!("{host}:90");
            let req = request(name, &control, &data, None, "build 1");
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
        assert_eq!(
            version.execute(db).await.unwrap(),
            [worker::WorkerVersion {
                worker: name.clone(),
                version: "build 1".into(),
            }]
        );
        DropWorker::new(name).execute(db).await.unwrap().unwrap();
        let remaining = GetWorkerVersion::default().execute(db).await.unwrap();
        let keys: Vec<_> = remaining.iter().map(|row| row.worker.as_str()).collect();
        assert_eq!(keys, ["WORKER-1", "worker-1"]);
    }

    #[tokio::test]
    async fn rejected_joins_neither_change_the_catalog_nor_notify() {
        let (service, mut intent) = setup().await;
        let initial = request("worker-1", "host:80", "host:90", None, "build 1");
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
            for version in ["build 1", "rejected build"] {
                let req = request(name, control, data, limit, version);
                let error = service.worker_join(req).await.unwrap_err();
                assert_eq!(
                    error.code(),
                    expected,
                    "{name} {control} {data} {limit:?} {version}"
                );
            }
        }
        for blank in ["", " \n"] {
            let req = request("worker-1", "host:80", "host:90", None, blank);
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
        let req = request("WORKER-1", "host:80", "host:90", Some(0), "build 1");
        let error = service.worker_join(req).await.unwrap_err();
        assert_eq!(error.code(), Unavailable);
        assert!(!error.message().contains("network_link"));
        assert!(!intent.has_changed().unwrap());
        assert_eq!(GetWorker::all().execute(db).await.unwrap(), before);
    }
}
