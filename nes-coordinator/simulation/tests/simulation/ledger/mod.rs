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

//! The client's statements to the coordinator and the coordinator's replies.
//!
//! The ledger never reads the catalog, so the end-state checks detect a confirmed write that is missing from the catalog.
//! Driver workloads draw their next statement from it.
//! A trial starts with a fixed logical source, physical source and sink, on two workers that are never dropped.

mod watch;

use crate::harness::Harness;
use anyhow::Result;
use madsim::rand::seq::IteratorRandom;
use madsim::rand::{Rng, thread_rng};
use model::error::{CodedError, ErrorCode};
use model::identifier::{QueryFragmentId, QueryId, SinkId, SourceId};
use model::name::WorkerName;
use model::query::query_fragment::CreateQueryFragment;
use model::query::{CreateQuery, DropQuery, GetQuery, QueryWithFragments};
use model::sink::CreateSink;
use model::source::logical::CreateLogicalSource;
use model::source::physical::CreatePhysicalSource;
use model::statement::{ParsedStatement, StatementResult};
use model::worker::endpoint::{DEFAULT_DATA_PORT, DEFAULT_HOST_PORT, NetworkAddr};
use model::worker::{CreateWorker, DropWorker};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, btree_map::Entry};
use tracing::info;

const LOGICAL_SOURCE_NAME: &str = "source";
const SINK_NAME: &str = "sink";

/// The first two registrations run the source and sink for every trial.
const PINNED: [RegistrationId; 2] = [0, 1];

/// Each registration gets a new ID, even when the worker name is reused.
/// Queries on the old registration still fail when that worker is dropped.
pub type RegistrationId = usize;

#[derive(PartialEq, Eq)]
enum Lifecycle {
    Created,
    Dropping,
    Dropped,
}

struct Registration {
    name: WorkerName,
    addr: NetworkAddr,
    lifecycle: Lifecycle,
}

pub struct LedgerQuery {
    lifecycle: Lifecycle,
    pub fragments: BTreeMap<QueryFragmentId, RegistrationId>,
}

impl LedgerQuery {
    pub fn is_dropped(&self) -> bool {
        self.lifecycle != Lifecycle::Created
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Operation {
    CreateWorker,
    DropWorker,
    CreateQuery,
    DropQuery,
}

/// The ledger's input for recording the reply of a sent statement.
pub enum Sent {
    CreateWorker(WorkerName, NetworkAddr),
    DropWorker(RegistrationId),
    CreateQuery(HashMap<WorkerName, RegistrationId>),
    DropQuery(QueryId),
}

pub struct Ledger {
    source: SourceId,
    sink: SinkId,
    registrations: Vec<Registration>,
    /// Workers with a create in flight, so no second create races it.
    registering: HashSet<WorkerName>,
    next_octet: u8,
    pub queries: BTreeMap<QueryId, LedgerQuery>,
}

impl Ledger {
    pub async fn setup(harness: &Harness) -> Self {
        let source_worker: (WorkerName, _) = (
            "W2".parse().unwrap(),
            NetworkAddr::new("192.168.1.2", DEFAULT_HOST_PORT).unwrap(),
        );
        let sink_worker: (WorkerName, _) = (
            "W3".parse().unwrap(),
            NetworkAddr::new("192.168.1.3", DEFAULT_HOST_PORT).unwrap(),
        );

        send_expecting(
            harness,
            ParsedStatement::CreateLogicalSource(CreateLogicalSource {
                name: LOGICAL_SOURCE_NAME.parse().unwrap(),
                schema: Default::default(),
                if_not_exists: false,
            }),
        )
        .await;
        for (name, addr) in [&source_worker, &sink_worker] {
            send_expecting(harness, build_create_worker(name.clone(), addr.clone())).await;
        }
        let StatementResult::CreatedPhysicalSource(source) = send_expecting(
            harness,
            ParsedStatement::CreatePhysicalSource(CreatePhysicalSource {
                logical_source: LOGICAL_SOURCE_NAME.parse().unwrap(),
                worker: source_worker.0.clone(),
                source_type: "File".parse().unwrap(),
                source_config: Default::default(),
                parser_config: Default::default(),
                if_not_exists: false,
            }),
        )
        .await
        else {
            panic!("a physical source create returned another kind of result");
        };
        let StatementResult::CreatedSink(sink) = send_expecting(
            harness,
            ParsedStatement::CreateSink(CreateSink {
                name: SINK_NAME.parse().unwrap(),
                worker: sink_worker.0.clone(),
                sink_type: "File".parse().unwrap(),
                schema: Default::default(),
                config: Default::default(),
                if_not_exists: false,
            }),
        )
        .await
        else {
            panic!("a sink create returned another kind of result");
        };

        Self {
            source: source.id,
            sink: sink.id,
            registrations: [source_worker, sink_worker]
                .map(|(name, addr)| Registration {
                    name,
                    addr,
                    lifecycle: Lifecycle::Created,
                })
                .into(),
            registering: HashSet::new(),
            next_octet: 4,
            queries: BTreeMap::new(),
        }
    }

    /// Returns `None` if the operation has no target, such as a drop with nothing left to drop.
    /// A drop reserves its target, so no concurrent drop picks it again.
    pub fn plan(&mut self, op: Operation) -> Option<(ParsedStatement, Sent)> {
        match op {
            Operation::CreateWorker => Some(self.plan_create_worker()),
            Operation::DropWorker => self.plan_drop_worker(),
            Operation::CreateQuery => Some(self.plan_create_query()),
            Operation::DropQuery => self.plan_drop_query(),
        }
    }

    /// Panics on a reply that contradicts the sent statement.
    pub fn record(&mut self, sent: Sent, reply: Result<StatementResult>) {
        match sent {
            Sent::CreateWorker(name, addr) => self.record_create_worker(name, addr, reply),
            Sent::DropWorker(id) => self.record_drop_worker(id, reply),
            Sent::CreateQuery(workers) => self.record_create_query(&workers, reply),
            Sent::DropQuery(id) => self.record_drop_query(id, reply),
        }
    }

    fn plan_create_worker(&mut self) -> (ParsedStatement, Sent) {
        let reusable = self
            .get_dropped_workers()
            .into_iter()
            .filter(|(name, _)| !self.registering.contains(name))
            .choose(&mut thread_rng());
        let (name, addr) = match reusable {
            Some((name, addr)) if thread_rng().gen_bool(0.5) => {
                info!("registering {name} again");
                (name, addr)
            }
            _ => {
                let octet = self.next_octet;
                self.next_octet = octet.checked_add(1).expect("ran out of worker IPs");
                (
                    format!("W{octet}").parse().unwrap(),
                    NetworkAddr::new(format!("192.168.1.{octet}"), DEFAULT_HOST_PORT).unwrap(),
                )
            }
        };
        self.registering.insert(name.clone());
        let statement = build_create_worker(name.clone(), addr.clone());
        (statement, Sent::CreateWorker(name, addr))
    }

    /// Workers that were dropped and have not registered again.
    fn get_dropped_workers(&self) -> Vec<(WorkerName, NetworkAddr)> {
        self.registrations
            .iter()
            .enumerate()
            .filter(|&(id, registration)| {
                registration.lifecycle == Lifecycle::Dropped
                    && !self.registrations[id + 1..]
                        .iter()
                        .any(|later| later.name == registration.name)
            })
            .map(|(_, registration)| (registration.name.clone(), registration.addr.clone()))
            .collect()
    }

    fn plan_drop_worker(&mut self) -> Option<(ParsedStatement, Sent)> {
        let id = self
            .get_created_workers()
            .filter(|id| !PINNED.contains(id))
            .choose(&mut thread_rng())?;
        let Registration {
            name, lifecycle, ..
        } = &mut self.registrations[id];
        *lifecycle = Lifecycle::Dropping;
        Some((
            ParsedStatement::DropWorker(DropWorker::new(name.clone())),
            Sent::DropWorker(id),
        ))
    }

    /// Places fragments only on workers without a drop in flight.
    /// The coordinator processes statements in arrival order, so a later drop fails the worker's fragments.
    fn plan_create_query(&self) -> (ParsedStatement, Sent) {
        let droppable: Vec<RegistrationId> = self
            .get_created_workers()
            .filter(|id| !PINNED.contains(id))
            .collect();
        let count = thread_rng().gen_range(0..=droppable.len());
        let workers: HashMap<WorkerName, RegistrationId> = droppable
            .into_iter()
            .choose_multiple(&mut thread_rng(), count)
            .into_iter()
            .chain(PINNED)
            .map(|id| (self.registrations[id].name.clone(), id))
            .collect();

        let statement = ParsedStatement::CreateQuery(CreateQuery {
            name: None,
            sql: format!("SELECT * FROM {LOGICAL_SOURCE_NAME} INTO {SINK_NAME}"),
            global_plan: vec![],
            fragments: workers
                .keys()
                .map(|name| CreateQueryFragment {
                    worker: name.clone(),
                    plan: vec![],
                    num_operators: 1,
                })
                .collect(),
            source_ids: BTreeSet::from([self.source]),
            sink_ids: BTreeSet::from([self.sink]),
            if_not_exists: false,
        });
        (statement, Sent::CreateQuery(workers))
    }

    fn plan_drop_query(&mut self) -> Option<(ParsedStatement, Sent)> {
        let (&id, query) = self
            .queries
            .iter_mut()
            .filter(|(_, query)| query.lifecycle == Lifecycle::Created)
            .choose(&mut thread_rng())?;
        query.lifecycle = Lifecycle::Dropping;
        Some((
            ParsedStatement::DropQuery(DropQuery::all().with_filters(GetQuery::all().with_id(id))),
            Sent::DropQuery(id),
        ))
    }

    /// Registering the same name during removal fails with `WorkerAlreadyExists`.
    fn record_create_worker(
        &mut self,
        name: WorkerName,
        addr: NetworkAddr,
        reply: Result<StatementResult>,
    ) {
        self.registering.remove(&name);
        match reply {
            Ok(StatementResult::CreatedWorker(worker)) => {
                assert_eq!(worker.name, name);
                assert_eq!(worker.host_addr.as_ref(), Some(&addr));
                self.registrations.push(Registration {
                    name,
                    addr,
                    lifecycle: Lifecycle::Created,
                });
            }
            Err(error)
                if error
                    .chain()
                    .find_map(|cause| cause.downcast_ref::<CodedError>())
                    .is_some_and(|coded| coded.code == ErrorCode::WorkerAlreadyExists) =>
            {
                assert!(
                    self.get_dropped_workers().contains(&(name.clone(), addr)),
                    "the create of {name} failed as already existing, but the client never dropped it: {error:#}"
                );
                info!("{name} is still being removed");
            }
            other => panic!("unexpected reply to the create of worker {name}: {other:?}"),
        }
    }

    fn record_drop_worker(&mut self, id: RegistrationId, reply: Result<StatementResult>) {
        let Registration {
            name,
            addr,
            lifecycle,
        } = &mut self.registrations[id];
        match reply {
            Ok(StatementResult::DroppedWorker(Some(worker))) => {
                assert_eq!(&worker.name, name);
                assert_eq!(worker.host_addr.as_ref(), Some(&*addr));
            }
            other => panic!("unexpected reply to the drop of worker {name}: {other:?}"),
        }
        *lifecycle = Lifecycle::Dropped;
    }

    fn record_create_query(
        &mut self,
        workers: &HashMap<WorkerName, RegistrationId>,
        reply: Result<StatementResult>,
    ) {
        let Ok(StatementResult::CreatedQuery(QueryWithFragments { query, fragments })) = reply
        else {
            panic!("unexpected reply to a query create: {reply:?}");
        };
        let Entry::Vacant(slot) = self.queries.entry(query.id) else {
            panic!("query {} already created", query.id);
        };
        slot.insert(LedgerQuery {
            lifecycle: Lifecycle::Created,
            fragments: fragments
                .into_iter()
                .map(|fragment| {
                    let registration = workers.get(&fragment.worker).unwrap_or_else(|| {
                        panic!(
                            "query {} has fragment {} on {}, which the client did not place it on",
                            query.id, fragment.id, fragment.worker
                        )
                    });
                    (fragment.id, *registration)
                })
                .collect(),
        });
    }

    fn record_drop_query(&mut self, id: QueryId, reply: Result<StatementResult>) {
        let Ok(StatementResult::DroppedQueries(dropped)) = reply else {
            panic!("unexpected reply to the drop of query {id}: {reply:?}");
        };
        let [dropped] = dropped.as_slice() else {
            panic!(
                "a drop by id must remove one query, removed {}",
                dropped.len()
            );
        };
        assert_eq!(
            dropped.id, id,
            "the drop of query {id} removed another query"
        );
        let query = self.queries.get_mut(&id).expect("dropped an unknown query");
        query.lifecycle = Lifecycle::Dropped;
    }

    pub fn get_created_workers(&self) -> impl Iterator<Item = RegistrationId> + '_ {
        self.registrations
            .iter()
            .enumerate()
            .filter(|(_, registration)| registration.lifecycle == Lifecycle::Created)
            .map(|(id, _)| id)
    }

    pub fn get_addr(&self, id: RegistrationId) -> &NetworkAddr {
        &self.registrations[id].addr
    }

    pub fn get_name(&self, id: RegistrationId) -> &WorkerName {
        &self.registrations[id].name
    }

    pub fn is_dropped(&self, id: RegistrationId) -> bool {
        self.registrations[id].lifecycle != Lifecycle::Created
    }
}

pub(super) fn build_create_worker(name: WorkerName, host_addr: NetworkAddr) -> ParsedStatement {
    ParsedStatement::CreateWorker(CreateWorker {
        name,
        data_addr: NetworkAddr::new(host_addr.host(), DEFAULT_DATA_PORT).unwrap(),
        host_addr: Some(host_addr),
        max_operators: None,
        peers: vec![],
        config: Default::default(),
        if_not_exists: false,
    })
}

async fn send_expecting(harness: &Harness, statement: ParsedStatement) -> StatementResult {
    let description = format!("{statement:?}");
    harness
        .send(statement)
        .await
        .unwrap_or_else(|e| panic!("the coordinator rejected {description}: {e:#}"))
}
