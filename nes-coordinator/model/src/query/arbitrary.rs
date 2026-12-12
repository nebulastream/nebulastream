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

use super::query_fragment::{
    self, CreateQueryFragment, DesiredQueryFragmentState, QueryFragmentState,
};
use super::*;
use crate::identifier::{QueryFragmentId, QueryId, SinkId, SourceId};
use crate::sink::{CreateAnonymousSink, CreateSink};
use crate::source::logical::CreateLogicalSource;
use crate::source::physical::{CreateAnonymousSource, CreatePhysicalSource};
use crate::worker::CreateWorker;
use crate::worker::endpoint::NetworkAddr;
use crate::{ConnectorKind, Execute};
use chrono::{DateTime, Utc};
use proptest::collection::vec;
use proptest::option;
use proptest::prelude::*;
use proptest::sample::{Index, select};
use sea_orm::Iterable;
use std::collections::BTreeSet;

// The link mask of the topology generator has 32 bits.
const MAX_WORKERS: usize = 32;
const MAX_NUM_FRAGMENTS: usize = 16;
const MAX_OPERATORS_PER_FRAGMENT: i32 = 12;
const NAME: &str = "[a-z][a-z0-9_]{2,29}";

#[derive(Debug, Clone)]
pub struct CreateQueryWithRefs {
    pub workers: Vec<CreateWorker>,
    pub logical_source: CreateLogicalSource,
    pub kind: ConnectorKind,
    pub connector_type: String,
    pub source_hosts: Vec<NetworkAddr>,
    pub sink_name: String,
    pub sink_host: NetworkAddr,
    pub query: CreateQuery,
}

impl Arbitrary for CreateQueryWithRefs {
    type Parameters = ();
    fn arbitrary_with(_: Self::Parameters) -> Self::Strategy {
        let placement = (
            any::<Index>(),
            any::<Index>(),
            any::<bool>(),
            vec(any::<u8>(), 0..8),
        );
        (
            CreateWorker::topology(1..=MAX_WORKERS),
            vec(placement, 1..=MAX_NUM_FRAGMENTS),
            any::<CreateLogicalSource>(),
            select(ConnectorKind::iter().collect::<Vec<_>>()),
            "[A-Za-z]{1,10}",
            NAME,
            any::<Index>(),
            option::of(any::<Identifier>()),
            vec(any::<u8>(), 0..8),
        )
            .prop_map(
                |(
                    workers,
                    placements,
                    logical_source,
                    kind,
                    connector_type,
                    sink_name,
                    sink_fragment,
                    name,
                    global_plan,
                )| {
                    // Fragments stay within each worker's remaining `max_operators`, or the catalog rejects the query.
                    // The per-fragment cap keeps test cases small.
                    let mut remaining: Vec<i32> = workers
                        .iter()
                        .map(|worker| worker.max_operators.unwrap_or(i32::MAX))
                        .collect();
                    let mut source_hosts = Vec::new();
                    let fragments: Vec<CreateQueryFragment> = placements
                        .into_iter()
                        .enumerate()
                        .map(|(i, (worker, operators, with_source, plan))| {
                            let idx = worker.index(workers.len());
                            let available = remaining[idx].min(MAX_OPERATORS_PER_FRAGMENT);
                            let num_operators = operators.index(available as usize + 1) as i32;
                            remaining[idx] -= num_operators;
                            let host_addr = workers[idx].host_addr.clone();
                            if i == 0 || with_source {
                                source_hosts.push(host_addr.clone());
                            }
                            CreateQueryFragment {
                                host_addr,
                                plan,
                                num_operators,
                            }
                        })
                        .collect();

                    let sink_host = sink_fragment.get(&fragments).host_addr.clone();
                    let sql = format!("SELECT * FROM {} INTO {};", logical_source.name, sink_name);
                    CreateQueryWithRefs {
                        workers,
                        logical_source,
                        kind,
                        connector_type,
                        source_hosts,
                        sink_name,
                        sink_host,
                        query: CreateQuery {
                            name,
                            sql,
                            global_plan,
                            fragments,
                            source_ids: Default::default(),
                            sink_ids: Default::default(),
                            if_not_exists: false,
                        },
                    }
                },
            )
            .boxed()
    }

    type Strategy = BoxedStrategy<Self>;
}

#[cfg(test)]
pub(super) fn two_worker_query() -> CreateQueryWithRefs {
    use crate::worker::endpoint::{DEFAULT_DATA_PORT, DEFAULT_HOST_PORT};

    let workers = ["source", "sink"].map(|host| CreateWorker {
        host_addr: NetworkAddr::new(host, DEFAULT_HOST_PORT).unwrap(),
        data_addr: NetworkAddr::new(host, DEFAULT_DATA_PORT).unwrap(),
        max_operators: Some(2),
        peers: vec![],
        config: Default::default(),
        if_not_exists: false,
    });
    let fragments = workers.each_ref().map(|worker| CreateQueryFragment {
        host_addr: worker.host_addr.clone(),
        num_operators: 1,
        plan: vec![],
    });
    let [source, sink] = &workers;
    CreateQueryWithRefs {
        source_hosts: vec![source.host_addr.clone()],
        sink_host: sink.host_addr.clone(),
        workers: workers.into(),
        logical_source: CreateLogicalSource {
            name: "input".parse().unwrap(),
            schema: Default::default(),
            if_not_exists: false,
        },
        kind: ConnectorKind::Shared,
        connector_type: "test".into(),
        sink_name: "output".into(),
        query: CreateQuery {
            name: Some("first_query".parse().unwrap()),
            sql: "SELECT * FROM input INTO output;".into(),
            global_plan: vec![],
            fragments: fragments.into(),
            source_ids: Default::default(),
            sink_ids: Default::default(),
            if_not_exists: false,
        },
    }
}

#[cfg(test)]
/// Both queries use both workers, but only one still needs the worker that goes offline.
#[derive(Debug, test_strategy::Arbitrary)]
pub(super) struct WorkerLoss {
    #[strategy(proptest::array::uniform3(select(vec![
        QueryFragmentState::Pending, QueryFragmentState::Started, QueryFragmentState::Running,
    ])))]
    live: [QueryFragmentState; 3],
    #[strategy(select(vec![QueryFragmentState::Completed, QueryFragmentState::Stopped]))]
    terminal: QueryFragmentState,
    #[strategy(select(vec![WorkerState::Unreachable, WorkerState::Removed]))]
    pub loss: WorkerState,
    pub loss_first: bool,
    pub drop_query: bool,
}

#[cfg(test)]
impl WorkerLoss {
    pub async fn setup(&self, db: &Database) -> [query_fragment::Model; 3] {
        let mut req = two_worker_query();
        let txn = db.begin().await.unwrap();
        setup_refs(&txn, &mut req).await;
        let affected = req.query.execute(&txn).await.unwrap().fragments;
        req.query.name = Some("control".parse().unwrap());
        let control = req.query.execute(&txn).await.unwrap().fragments;
        txn.commit().await.unwrap();

        let prepare = async |fragments: &[query_fragment::Model], host: &NetworkAddr, state| {
            let fragment = fragments.iter().find(|f| f.host_addr == *host).unwrap();
            walk_one(fragment, state, db).await
        };
        let [on_lost, affected_live, control_live] = self.live;
        let survivor = &req.source_hosts[0];
        prepare(&control, &req.sink_host, self.terminal).await;
        [
            prepare(&affected, &req.sink_host, on_lost).await,
            prepare(&affected, survivor, affected_live).await,
            prepare(&control, survivor, control_live).await,
        ]
    }
}

/// No time, or a whole second between 1970 and 2100.
fn timestamp() -> impl Strategy<Value = Option<DateTime<Utc>>> {
    option::of((0..4_102_444_800i64).prop_map(|secs| {
        DateTime::from_timestamp(secs, 0).expect("the range is within chrono's bounds")
    }))
}

/// A query row without an error, with a state that need not match its timestamps.
impl Arbitrary for Model {
    type Parameters = ();
    type Strategy = BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        (
            any::<QueryId>(),
            any::<Identifier>(),
            any::<String>(),
            vec(any::<u8>(), 0..8),
            select(QueryState::iter().collect::<Vec<_>>()),
            select(DesiredQueryState::iter().collect::<Vec<_>>()),
            option::of(select(StopMode::iter().collect::<Vec<_>>())),
            timestamp(),
            timestamp(),
        )
            .prop_map(
                |(
                    id,
                    name,
                    sql,
                    global_plan,
                    state,
                    desired_state,
                    stop_mode,
                    start_timestamp,
                    stop_timestamp,
                )| Self {
                    id,
                    name,
                    sql,
                    global_plan,
                    state,
                    desired_state,
                    stop_mode,
                    start_timestamp,
                    stop_timestamp,
                    error: None,
                },
            )
            .boxed()
    }
}

/// A fragment row without an error, with a state that need not match its timestamps.
impl Arbitrary for query_fragment::Model {
    type Parameters = ();
    type Strategy = BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        (
            any::<QueryFragmentId>(),
            any::<QueryId>(),
            any::<NetworkAddr>(),
            vec(any::<u8>(), 0..8),
            1..=MAX_OPERATORS_PER_FRAGMENT,
            select(QueryFragmentState::iter().collect::<Vec<_>>()),
            select(DesiredQueryFragmentState::iter().collect::<Vec<_>>()),
            timestamp(),
            timestamp(),
            timestamp(),
        )
            .prop_map(
                |(
                    id,
                    query_id,
                    host_addr,
                    plan,
                    num_operators,
                    current_state,
                    desired_state,
                    start_timestamp,
                    stop_timestamp,
                    last_observed_at,
                )| Self {
                    id,
                    query_id,
                    host_addr,
                    plan,
                    num_operators,
                    current_state,
                    desired_state,
                    start_timestamp,
                    stop_timestamp,
                    error: None,
                    last_observed_at,
                },
            )
            .boxed()
    }
}

impl Arbitrary for QueryWithFragments {
    type Parameters = ();
    type Strategy = BoxedStrategy<Self>;
    fn arbitrary_with((): ()) -> Self::Strategy {
        (
            any::<Model>(),
            vec(any::<query_fragment::Model>(), 0..=MAX_NUM_FRAGMENTS),
        )
            .prop_map(|(query, mut fragments)| {
                fragments.iter_mut().for_each(|f| f.query_id = query.id);
                Self::new(query, fragments)
            })
            .boxed()
    }
}

pub async fn setup_refs(db: &impl ConnectionTrait, req: &mut CreateQueryWithRefs) {
    for w in &req.workers {
        w.execute(db).await.unwrap();
    }
    req.logical_source.execute(db).await.unwrap();
    (req.query.source_ids, req.query.sink_ids) = create_connectors(db, req, req.kind).await;
}

#[cfg(test)]
impl CreateQueryWithRefs {
    pub(crate) async fn refresh_owned_connectors(&mut self, db: &impl ConnectionTrait) {
        if self.kind != ConnectorKind::Shared {
            (self.query.source_ids, self.query.sink_ids) =
                create_connectors(db, self, self.kind).await;
        }
    }
}

pub(super) async fn create_connectors(
    db: &impl ConnectionTrait,
    req: &CreateQueryWithRefs,
    kind: ConnectorKind,
) -> (BTreeSet<SourceId>, BTreeSet<SinkId>) {
    let shared = kind == ConnectorKind::Shared;
    let internal = kind == ConnectorKind::Internal;
    let mut source_ids = BTreeSet::new();
    for host_addr in &req.source_hosts {
        let source = if shared {
            let source = CreatePhysicalSource {
                logical_source: req.logical_source.name.clone(),
                host_addr: host_addr.clone(),
                source_type: req.connector_type.parse().unwrap(),
                source_config: Default::default(),
                parser_config: Default::default(),
                if_not_exists: false,
            };
            source.execute(db).await
        } else {
            let source = CreateAnonymousSource {
                source_type: req.connector_type.parse().unwrap(),
                source_config: Default::default(),
                parser_config: Default::default(),
                host_addr: host_addr.clone(),
                internal,
            };
            source.execute(db).await
        };
        source_ids.insert(source.unwrap().id);
    }
    let sink = if shared {
        let sink = CreateSink {
            name: req.sink_name.parse().unwrap(),
            host_addr: req.sink_host.clone(),
            sink_type: req.connector_type.parse().unwrap(),
            schema: Default::default(),
            config: Default::default(),
            if_not_exists: false,
        };
        sink.execute(db).await
    } else {
        let sink = CreateAnonymousSink {
            sink_type: req.connector_type.parse().unwrap(),
            schema: Default::default(),
            config: Default::default(),
            host_addr: req.sink_host.clone(),
            internal,
        };
        sink.execute(db).await
    };
    (source_ids, BTreeSet::from([sink.unwrap().id]))
}
