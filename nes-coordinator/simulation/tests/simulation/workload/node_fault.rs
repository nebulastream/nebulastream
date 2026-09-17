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

//! Failure-injection workload that applies a fault to a share of the worker nodes and reverts it later.
//!
//! Each victim draws a separate start time and end time, so one schedule covers a correlated outage with staggered recovery
//! (`start = 10`, `end = [11, 15]`), overlapping windows (`start = [10, 25]`, `end = [25, 40]`),
//! and one window for all victims (`start = 12`, `end = 38`).

use crate::harness::Harness;
use crate::workload::Seconds;
use madsim::net::NetSim;
use madsim::rand::seq::SliceRandom;
use madsim::rand::thread_rng;
use madsim::runtime::Handle;
use madsim::task::NodeId;
use serde::Deserialize;
use std::time::Duration;
use tokio::time::Instant;
use tracing::info;

#[derive(Debug, Deserialize)]
pub enum Action {
    /// Kills the node and restarts it without its fragments.
    Kill,
    /// The node stays reachable for the network but makes no progress, so the controller's RPC and probe timeouts have to fire.
    Pause,
    /// Drops every packet to and from the node, which keeps its fragments.
    Clog,
}

/// Only workers that exist at the earliest start can be victims.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeFaultWorkload {
    pub action: Action,
    pub rate: f64,
    pub start: Seconds,
    pub end: Seconds,
}

#[derive(Debug)]
enum Event {
    Apply(NodeId),
    Revert(NodeId),
}

impl NodeFaultWorkload {
    pub async fn run(&self, harness: &Harness) {
        info!(
            "NodeFault {:?}: start={:?} end={:?} rate={:.0}%",
            self.action,
            self.start,
            self.end,
            self.rate * 100.0,
        );

        let origin = Instant::now();
        tokio::time::sleep_until(origin + Duration::from_secs(self.start.lo())).await;

        let candidates: Vec<NodeId> = harness.workers.borrow().values().copied().collect();
        // The fault hits at least one worker, so the trial cannot pass without it.
        let count = ((candidates.len() as f64 * self.rate).round() as usize).max(1);
        // The sort is stable, so a victim's revert stays after its apply when both have the same time.
        let mut events: Vec<(Duration, Event)> = candidates
            .choose_multiple(&mut thread_rng(), count)
            .flat_map(|&id| {
                [
                    (self.start.draw(), Event::Apply(id)),
                    (self.end.draw(), Event::Revert(id)),
                ]
            })
            .collect();
        events.sort_by_key(|&(at, _)| at);

        for (at, event) in events {
            tokio::time::sleep_until(origin + at).await;
            info!("NodeFault {:?}: {event:?}", self.action);
            match (event, &self.action) {
                (Event::Apply(id), Action::Kill) => Handle::current().kill(id),
                (Event::Apply(id), Action::Pause) => Handle::current().pause(id),
                (Event::Apply(id), Action::Clog) => NetSim::current().clog_node(id),
                (Event::Revert(id), Action::Kill) => harness.restart(id),
                (Event::Revert(id), Action::Pause) => Handle::current().resume(id),
                (Event::Revert(id), Action::Clog) => NetSim::current().unclog_node(id),
            }
        }
    }
}
