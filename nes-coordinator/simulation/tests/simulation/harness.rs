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

//! Starts the coordinator and the worker nodes of one trial inside madsim, and sends the workloads' statements to the coordinator.
//! madsim assigns an IP to one node only, so an address that is registered again restarts its earlier node.

use crate::worker::{WorkerRpcServiceServer, WorkerService, extract_fragment_id};
use anyhow::Result;
use controller::worker_client::remote::WorkerRpcServiceClient;
use controller::worker_client::remote::worker_rpc_service::WorkerStatusRequest;
use madsim::net::NetSim;
use madsim::runtime::{Handle, NodeHandle};
use madsim::task::NodeId;
use model::database::{Database, StateBackend};
use model::identifier::QueryFragmentId;
use model::name::Identifier;
use model::query::GetQuery;
use model::statement::{ParsedStatement, Statement, StatementResult, Wait, Watched};
use model::worker::endpoint::{DEFAULT_HOST_PORT, NetworkAddr};
use model::worker::{CreateWorker, DropWorker};
use request_handler::Client;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::ops::Range;
use std::time::Duration;
use tonic::transport::Server;
use tracing::debug;

/// The coordinator replies to a statement immediately, and to a watch by the end of its timeout,
/// so a reply that takes this much longer in simulated time means that the request handler is stuck.
const REPLY_TIMEOUT: Duration = Duration::from_secs(30);

/// The lower bound is above zero, so no trial relies on instant delivery.
pub const DEFAULT_SEND_LATENCY: Range<Duration> =
    Duration::from_millis(1)..Duration::from_millis(100);

pub struct Harness {
    client: Client,
    coordinator: NodeHandle,
    /// Every worker node of this harness, also those of dropped workers.
    nodes: RefCell<HashMap<NetworkAddr, NodeId>>,
    pub workers: RefCell<HashMap<Identifier, NodeId>>,
}

pub async fn move_worker() -> Result<()> {
    use crate::ledger::{Ledger, Operation, build_create_worker};
    use model::statement::Until;
    use tokio::time::sleep;

    let harness = Harness::start();
    let mut ledger = Ledger::setup(&harness).await;
    let name = ledger.get_name(0).clone();
    let old = ledger.get_addr(0).clone();
    let new = NetworkAddr::new("192.168.1.4", DEFAULT_HOST_PORT)?;

    // Let the controller connect, then drop only the registration so the old process can still accept a misplaced fragment.
    sleep(Duration::from_secs(1)).await;
    harness
        .send_to_coordinator(ParsedStatement::DropWorker(DropWorker::new(name.clone())))
        .await?;
    // Allow removal to finish and register again before the next five-second poll.
    sleep(Duration::from_secs(1)).await;
    harness.send(build_create_worker(name, new.clone())).await?;

    let (query, _) = ledger.plan(Operation::CreateQuery).unwrap();
    harness.send(query).await?;
    let wait = Wait {
        until: Until::Running,
        timeout: Some(REPLY_TIMEOUT),
    };
    assert!(!harness.watch(GetQuery::all(), wait).await?.expired);
    assert!(harness.get_worker_fragments(&old).await.is_empty());
    assert_eq!(harness.get_worker_fragments(&new).await.len(), 1);
    Ok(())
}

impl Harness {
    pub fn start() -> Self {
        let (sender, receiver) = async_channel::bounded(16);
        let coordinator = Handle::current()
            .create_node()
            .name("coordinator")
            .ip(Ipv4Addr::new(192, 168, 1, 1).into())
            .init(move || {
                let receiver = receiver.clone();
                async move {
                    // A file catalog opens several connections, and the simulation runs them all on one thread,
                    // so a connection that waits for the write lock would block the one that holds it.
                    let db = Database::open(StateBackend::Memory)
                        .await
                        .expect("failed to open the database");
                    request_handler::run(db, None, None, receiver).await;
                }
            })
            .build();
        Self::degrade_network(DEFAULT_SEND_LATENCY, 0.0);
        Self {
            client: Client::new(sender),
            coordinator,
            nodes: RefCell::default(),
            workers: RefCell::default(),
        }
    }

    /// Starts a worker's node before sending its create, and stops the node after a failed create or after a drop, failed or not.
    pub async fn send(&self, statement: ParsedStatement) -> Result<StatementResult> {
        match statement {
            ParsedStatement::CreateWorker(create) => self.create_worker(create).await,
            ParsedStatement::DropWorker(drop) => self.drop_worker(drop).await,
            other => self.send_to_coordinator(other).await,
        }
    }

    async fn send_to_coordinator(&self, statement: ParsedStatement) -> Result<StatementResult> {
        let reply = self.client.send(Statement::Parsed(statement));
        tokio::time::timeout(REPLY_TIMEOUT, reply)
            .await
            .unwrap_or_else(|_| panic!("the coordinator did not reply within {REPLY_TIMEOUT:?}"))
    }

    /// Every watch in the simulation has a timeout, so a lost reply fails the trial instead of hanging it.
    pub async fn watch(&self, read: GetQuery, wait: Wait) -> Result<Watched> {
        let bound = wait.timeout.expect("a watch without a timeout") + REPLY_TIMEOUT;
        tokio::time::timeout(bound, self.client.watch(read, wait))
            .await
            .unwrap_or_else(|_| panic!("the coordinator did not reply to a watch within {bound:?}"))
    }

    async fn create_worker(&self, create: CreateWorker) -> Result<StatementResult> {
        debug!("{:?} starting", create.name);

        let name = create.name.clone();
        let addr = create
            .host_addr
            .as_ref()
            .expect("simulated workers use gRPC");
        let node = if let Some(node) = self.nodes.borrow().get(addr).copied() {
            Handle::current().restart(node);
            node
        } else {
            let node = Handle::current()
                .create_node()
                .name(addr.to_string())
                .ip(addr.host().parse()?)
                .init(move || async move {
                    Server::builder()
                        .add_service(WorkerRpcServiceServer::new(WorkerService::default()))
                        .serve(SocketAddr::from((Ipv4Addr::UNSPECIFIED, DEFAULT_HOST_PORT)))
                        .await
                        .expect("worker could not be started");
                })
                .build()
                .id();
            self.nodes.borrow_mut().insert(addr.clone(), node);
            node
        };
        self.workers.borrow_mut().insert(name.clone(), node);

        let result = self
            .send_to_coordinator(ParsedStatement::CreateWorker(create))
            .await;
        if result.is_err() {
            self.workers.borrow_mut().remove(&name);
            Handle::current().kill(node);
        }
        result
    }

    async fn drop_worker(&self, drop: DropWorker) -> Result<StatementResult> {
        debug!("{:?} stopping", drop.name);

        let result = self
            .send_to_coordinator(ParsedStatement::DropWorker(drop.clone()))
            .await;

        let node = self
            .workers
            .borrow_mut()
            .remove(&drop.name)
            .expect("dropped a worker that the harness never created");
        Handle::current().send_ctrl_c(node);

        result
    }

    /// Does nothing for a worker that was dropped while it was down, or that runs again because its address was registered again.
    /// A restart of a running node would keep its old socket bound, and the new server could not start.
    pub fn restart(&self, id: NodeId) {
        let handle = Handle::current();
        if handle.is_exit(id) && self.workers.borrow().values().any(|&worker| worker == id) {
            handle.restart(id);
        }
    }

    pub fn degrade_network(send_latency: Range<Duration>, packet_loss_rate: f64) {
        NetSim::current().update_config(|cfg| {
            cfg.send_latency = send_latency;
            cfg.packet_loss_rate = packet_loss_rate;
        });
    }

    pub async fn get_worker_fragments(&self, addr: &NetworkAddr) -> HashSet<QueryFragmentId> {
        let addr = addr.clone();
        // The request runs on the coordinator's node, because the main node of the simulation has no IP and cannot connect.
        self.coordinator
            .spawn(async move {
                WorkerRpcServiceClient::connect(format!("http://{addr}"))
                    .await
                    .unwrap_or_else(|e| panic!("failed to connect to {addr}: {e}"))
                    .request_status(WorkerStatusRequest {
                        after_unix_timestamp_in_milli_seconds: 0,
                    })
                    .await
                    .unwrap_or_else(|e| panic!("{addr} did not report its status: {e}"))
                    .into_inner()
            })
            .await
            .expect("the worker status request did not complete")
            .active_queries
            .into_iter()
            .map(|q| QueryFragmentId::new(extract_fragment_id(q.query_id.as_ref())))
            .collect()
    }
}
