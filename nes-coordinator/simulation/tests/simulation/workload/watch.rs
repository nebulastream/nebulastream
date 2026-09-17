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

//! Driver workload that waits on queries while the other workloads change them, and checks each reply against the ledger.

use crate::harness::Harness;
use crate::ledger::Ledger;
use crate::workload::{Seconds, pick_offsets};
use futures::future::join_all;
use serde::Deserialize;
use std::cell::RefCell;
use tokio::time::Instant;
use tracing::info;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WatchWorkload {
    pub begin: u64,
    pub end: u64,
    pub num_ops: usize,
    pub timeout: Seconds,
    /// A watch that matches no query does not count as released.
    #[serde(default)]
    pub min_released: usize,
    #[serde(default)]
    pub min_expired: usize,
}

impl WatchWorkload {
    pub async fn run(&self, ledger: &RefCell<Ledger>, harness: &Harness) {
        info!(
            "Watch: running {} watches between ({}s..{}s) with a timeout of {:?}",
            self.num_ops, self.begin, self.end, self.timeout
        );

        let start = Instant::now();
        let watches = pick_offsets(self.num_ops, self.begin, self.end)
            .into_iter()
            .map(|offset| async move {
                tokio::time::sleep_until(start + offset).await;
                let (read, wait, sent) = ledger.borrow().plan_watch(self.timeout.draw());
                let reply = harness.watch(read, wait).await;
                ledger.borrow().record_watch(sent, reply)
            });
        let outcomes = join_all(watches).await;

        let count = |expired| outcomes.iter().filter(|&&o| o == Some(expired)).count();
        let (released, expired) = (count(false), count(true));
        assert!(
            released >= self.min_released && expired >= self.min_expired,
            "Watch: {released} watches were released and {expired} expired, expect at least {} and {}",
            self.min_released,
            self.min_expired
        );
    }
}
