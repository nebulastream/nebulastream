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

//! A hard stop must reach a surviving worker while its graceful stop is still pending.

use crate::harness::Harness;
use crate::ledger::{Ledger, Operation};
use crate::worker::{StopAction, WorkerEvent};
use controller::worker_client::remote::worker_rpc_service::QueryTerminationType::{
    Graceful, HardStop,
};
use model::query::query_fragment::QueryFragmentState;
use model::query::query_state::QueryState;
use model::query::{GetQuery, StopQuery};
use model::statement::{ParsedStatement, StatementResult, Until, Wait};
use model::worker::DropWorker;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::{sleep, timeout};

// With at most 2 ms per packet, this covers the status request, its reply and any resulting stop.
const ROUND: Duration = Duration::from_millis(50);

pub async fn in_flight_stop_escalation() {
    let (harness, events) = Harness::start_with_worker_events();
    Harness::degrade_network(Duration::from_millis(1)..Duration::from_millis(2), 0.0);
    let mut ledger = Ledger::setup(&harness).await;
    let (create, _) = ledger.plan(Operation::CreateQuery).unwrap();
    let StatementResult::CreatedQuery(created) = harness.send(create).await.unwrap() else {
        panic!("expected a created query");
    };
    let [peer, survivor] = created.fragments.as_slice() else {
        panic!("expected one fragment on each worker");
    };
    let read = GetQuery::all().with_id(created.query.id);
    let watch = async |until| {
        let wait = Wait {
            until,
            timeout: Some(Duration::from_secs(30)),
        };
        let observed = harness.watch(read.clone(), wait).await.unwrap();
        assert!(!observed.expired, "wait for {until:?} expired");
        observed.rows.into_iter().next().unwrap()
    };
    assert_eq!(watch(Until::Running).await.query.state, QueryState::Running);
    while let Ok(event) = events.try_recv() {
        assert!(matches!(event, WorkerEvent::Status(_)));
    }

    let stop = ParsedStatement::StopQuery(StopQuery::all().with_filters(read.clone()));
    let next_stop = async |expected| loop {
        if let WorkerEvent::Stop(id, mode, reply) = events.recv().await.unwrap() {
            assert_eq!(mode, expected);
            return (id, reply);
        }
    };
    let expect_hard_stop = async || {
        let (id, reply) = next_stop(HardStop).await;
        assert_eq!(id, survivor.id);
        reply
    };
    let repeat_stop = async || {
        harness.send(stop.clone()).await.unwrap();
        sleep(ROUND).await;
        let mut polled = false;
        while let Ok(event) = events.try_recv() {
            match event {
                WorkerEvent::Status(addr) => polled |= addr == survivor.host_addr,
                WorkerEvent::Stop(id, mode, _) => panic!("duplicate stop for {id} ({mode:?})"),
            }
        }
        assert!(polled, "the controller skipped the surviving worker");
    };
    let ignore_stop = async |reply: oneshot::Sender<StopAction>| {
        reply.send(StopAction::Ignore).unwrap();
        sleep(ROUND).await;
        assert!(events.is_empty(), "a stop reply triggered another round");
    };

    // Both hard requests must arrive before the two-second RPC timeout can end the graceful stop.
    timeout(Duration::from_secs(1), async {
        harness.send(stop.clone()).await.unwrap();
        let mut requests = [next_stop(Graceful).await, next_stop(Graceful).await];
        requests.sort_by_key(|(id, _)| *id != peer.id);
        let [(peer_id, _peer_reply), (id, graceful)] = requests;
        assert_eq!((peer_id, id), (peer.id, survivor.id));
        repeat_stop().await;

        // Keep the peer's graceful reply pending so removal fails its fragment and triggers escalation.
        let remove = ParsedStatement::DropWorker(DropWorker::new(peer.host_addr.clone()));
        harness.send(remove).await.unwrap();
        let hard = expect_hard_stop().await;
        repeat_stop().await;

        ignore_stop(hard).await;
        harness.send(stop.clone()).await.unwrap();
        let retry = expect_hard_stop().await;

        // A late graceful reply must leave the hard stop in flight.
        ignore_stop(graceful).await;
        repeat_stop().await;
        retry.send(StopAction::Apply).unwrap();
    })
    .await
    .expect("hard stop and retry must precede the graceful RPC timeout");

    // The peer's failure already made the query terminal, so wait for a fresh status from the survivor.
    let observed = watch(Until::Fresh).await;
    let fragment = observed
        .fragments
        .iter()
        .find(|f| f.id == survivor.id)
        .unwrap();
    assert_eq!(fragment.current_state, QueryFragmentState::Stopped);
}
