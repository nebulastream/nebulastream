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

//! Workloads that make up a trial.

pub mod degradation;
pub mod node_fault;
pub mod ops;
pub mod watch;

use crate::harness::Harness;
use crate::ledger::{Ledger, Operation};
use anyhow::{Result, ensure};
use degradation::DegradationWorkload;
use madsim::rand::{Rng, thread_rng};
use node_fault::NodeFaultWorkload;
use ops::OpsWorkload;
use serde::Deserialize;
use std::cell::RefCell;
use std::time::Duration;
use tracing::debug;
use watch::WatchWorkload;

#[derive(Debug, Deserialize)]
#[serde(tag = "name")]
pub enum Workload {
    Worker(OpsWorkload),
    Query(OpsWorkload),
    NodeFault(NodeFaultWorkload),
    Degradation(DegradationWorkload),
    Watch(WatchWorkload),
}

impl Workload {
    pub fn validate(&self, title: &str, timeout: u64) -> Result<()> {
        let (well_formed, rate, end) = match self {
            Self::Worker(ops) | Self::Query(ops) => (true, 0.0, ops.end),
            // Every victim's fault ends after it starts.
            Self::NodeFault(fault @ NodeFaultWorkload { start, end, .. }) => (
                [start.lo(), start.hi(), end.lo(), end.hi()].is_sorted() && start.lo() < end.hi(),
                fault.rate,
                end.hi(),
            ),
            Self::Degradation(degradation) => (
                degradation.begin < degradation.end,
                degradation.loss_rate,
                degradation.end,
            ),
            // The last watch can start at the window's end and replies by the end of its timeout.
            Self::Watch(watch) => (true, 0.0, watch.end + watch.timeout.hi()),
        };
        ensure!(
            well_formed,
            "trial '{title}': {self:?} has an empty or inverted time range"
        );
        ensure!(
            (0.0..=1.0).contains(&rate),
            "trial '{title}': {self:?} has a rate outside [0, 1]"
        );
        ensure!(
            end < timeout,
            "trial '{title}': {self:?} is still active at the timeout of {timeout}s"
        );
        Ok(())
    }

    pub async fn run(&self, ledger: &RefCell<Ledger>, harness: &Harness) {
        use Operation::{CreateQuery, CreateWorker, DropQuery, DropWorker};
        match self {
            Self::Worker(ops) => ops.run(CreateWorker, DropWorker, ledger, harness).await,
            Self::Query(ops) => ops.run(CreateQuery, DropQuery, ledger, harness).await,
            Self::NodeFault(fault) => fault.run(harness).await,
            Self::Degradation(degradation) => degradation.run().await,
            Self::Watch(watch) => watch.run(ledger, harness).await,
        }
    }
}

/// Sorted, because the driver waits for each offset in turn.
pub fn pick_offsets(num_ops: usize, begin: u64, end: u64) -> Vec<Duration> {
    let [begin_ms, end_ms] = [begin, end].map(|secs| {
        secs.checked_mul(1000)
            .expect("the operation window does not fit in milliseconds")
    });
    let mut offsets: Vec<Duration> = (0..num_ops)
        .map(|_| Duration::from_millis(thread_rng().gen_range(begin_ms..=end_ms)))
        .collect();
    offsets.sort_unstable();

    debug!(offsets = %offsets.iter().map(|d| format!("{}ms", d.as_millis())).collect::<Vec<_>>().join(", "));
    offsets
}

/// A number of seconds: one value, or a range `[lo, hi)` with a separate value for each draw.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(untagged)]
pub enum Seconds {
    At(u64),
    Between(u64, u64),
}

impl Seconds {
    pub const fn lo(self) -> u64 {
        match self {
            Self::At(at) | Self::Between(at, _) => at,
        }
    }

    pub const fn hi(self) -> u64 {
        match self {
            Self::At(at) | Self::Between(_, at) => at,
        }
    }

    pub fn draw(self) -> Duration {
        let [lo, hi] = [self.lo(), self.hi()].map(Duration::from_secs);
        if lo == hi {
            lo
        } else {
            thread_rng().gen_range(lo..hi)
        }
    }
}
