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

//! The client's watches, and the checks of each reply against the ledger.
//!
//! The checks rely only on the client's statements and the coordinator's replies:
//! a query leaves the catalog or stops only after the client dropped it,
//! and it fails only after the client dropped one of its hosts,
//! because the fake worker never reports an error and the controller retries a start for longer than any trial.

use super::Ledger;
use anyhow::Result;
use madsim::rand::seq::IteratorRandom;
use madsim::rand::{Rng, thread_rng};
use model::identifier::QueryId;
use model::query::GetQuery;
use model::query::query_state::QueryState;
use model::statement::{Until, Wait, Watched};
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::time::Instant;

/// The maximum delay of the request handler past a watch's timeout, and for the reply to a watch that matches no query.
/// madsim sleeps at least 1 ms, and the release check reads the catalog, which takes no simulated time.
const SLACK: Duration = Duration::from_millis(10);

/// The ledger's input for checking the reply of a sent watch.
pub struct SentWatch {
    ids: Vec<QueryId>,
    wait: Wait,
    at: Instant,
}

impl Ledger {
    /// Call it right before sending the watch, because the reply check measures the elapsed time from this call.
    pub fn plan_watch(&self, timeout: Duration) -> (GetQuery, Wait, SentWatch) {
        let dropped = thread_rng().gen_bool(0.5);
        let count = thread_rng().gen_range(1..=3);
        let mut ids: Vec<QueryId> = self
            .queries
            .iter()
            .filter(|(_, query)| query.is_dropped() == dropped)
            .map(|(&id, _)| id)
            .choose_multiple(&mut thread_rng(), count);
        if ids.is_empty() || thread_rng().gen_bool(0.1) {
            // Catalog ids count up from 1, so no trial reaches this one.
            ids = vec![QueryId::new(i64::MAX)];
        }
        let wait = Wait {
            until: [Until::Running, Until::Terminated, Until::Fresh][thread_rng().gen_range(0..3)],
            timeout: Some(timeout),
        };
        let sent = SentWatch {
            ids: ids.clone(),
            wait,
            at: Instant::now(),
        };
        (GetQuery::all().with_ids(ids), wait, sent)
    }

    /// Panics on a reply that contradicts the ledger.
    /// Returns whether the watch expired, or `None` for a watch that matches no query.
    pub fn record_watch(&self, sent: SentWatch, reply: Result<Watched>) -> Option<bool> {
        let SentWatch { ids, wait, at } = sent;
        let elapsed = at.elapsed();
        let timeout = wait.timeout.expect("a watch without a timeout");
        let Watched { rows, expired } =
            reply.unwrap_or_else(|e| panic!("the watch of {ids:?} failed: {e:#}"));
        let context = format!(
            "the {:?} watch of {ids:?} with a timeout of {timeout:?}, replied after {elapsed:?} with expired={expired}",
            wait.until
        );

        if ids == [QueryId::new(i64::MAX)] {
            assert!(
                rows.is_empty() && !expired && elapsed <= SLACK,
                "{context}: a watch that matches no query replies immediately with nothing"
            );
            return None;
        }
        assert!(
            elapsed <= timeout + SLACK,
            "{context}: replied later than its timeout"
        );
        assert!(
            !expired || elapsed >= timeout,
            "{context}: expired before its timeout"
        );

        let returned: BTreeSet<QueryId> = rows.iter().map(|row| row.query.id).collect();
        assert!(
            returned.len() == rows.len() && returned.iter().all(|id| ids.contains(id)),
            "{context}: returned {returned:?}, which are not the watched queries"
        );
        for id in ids.iter().filter(|&id| !returned.contains(id)) {
            assert!(
                self.queries[id].is_dropped(),
                "{context}: query {id} is missing, but the client never dropped it"
            );
        }
        for row in &rows {
            let id = row.query.id;
            let query = &self.queries[&id];
            match row.query.state {
                QueryState::Failed => assert!(
                    query.fragments.values().any(|&host| self.is_dropped(host)),
                    "{context}: query {id} failed, but the client never dropped one of its hosts"
                ),
                QueryState::Stopped => assert!(
                    query.is_dropped(),
                    "{context}: query {id} stopped, but the client never dropped it"
                ),
                QueryState::Completed => panic!(
                    "{context}: query {id} completed, but the fake worker never completes a fragment"
                ),
                QueryState::Pending | QueryState::Started | QueryState::Running => {}
            }
        }

        // The rule of Fresh depends on fragment observations and worker states outside the ledger,
        // so the request handler's unit tests cover it.
        let reached: fn(QueryState) -> bool = match wait.until {
            Until::Running => |state| state == QueryState::Running || state.is_terminal(),
            Until::Terminated => |state| state.is_terminal(),
            Until::Fresh => return Some(expired),
        };
        assert!(
            expired != rows.iter().all(|row| reached(row.query.state)),
            "{context}: the reply does not match its condition, the rows are {:?}",
            rows.iter()
                .map(|row| (row.query.id, row.query.state))
                .collect::<Vec<_>>()
        );
        Some(expired)
    }
}
