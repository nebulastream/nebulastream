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

//! This file holds the rules for releasing a parked reply.
//! Each rule is a function over values (catalog rows, worker states, a clock reading), so its tests need no database or runtime.

use chrono::{DateTime, Utc};
use model::identifier::QueryId;
use model::name::Identifier;
use model::query::QueryWithFragments;
use model::query::query_fragment::QueryFragmentState;
use model::query::query_state::QueryState;
use model::statement::Watched;
use model::worker::WorkerState;
use std::collections::{BTreeSet, HashMap};
use tokio::time::Instant;

/// One wake-up's catalog read for the parked replies.
pub(super) struct Observation {
    /// A deadline at or before this time has passed.
    pub at: Instant,
    pub queries: HashMap<QueryId, QueryWithFragments>,
    pub worker_states: HashMap<Identifier, WorkerState>,
}

pub(super) enum Condition {
    Running,
    Terminated,
    /// A running fragment with an observation at this time or later is fresh.
    FreshSince(DateTime<Utc>),
}

/// Replies that wait for their condition or deadline.
pub(super) struct ParkedReplies<R>(Vec<ParkedReply<R>>);

impl<R> Default for ParkedReplies<R> {
    fn default() -> Self {
        Self(Vec::new())
    }
}

struct ParkedReply<R> {
    ids: Vec<QueryId>,
    condition: Condition,
    deadline: Option<Instant>,
    reply_to: R,
}

impl<R> ParkedReplies<R> {
    pub fn park(
        &mut self,
        ids: Vec<QueryId>,
        condition: Condition,
        deadline: Option<Instant>,
        reply_to: R,
    ) {
        self.0.push(ParkedReply {
            ids,
            condition,
            deadline,
            reply_to,
        });
    }

    /// A client that stopped waiting would otherwise leave its reply parked, possibly forever.
    pub fn discard(&mut self, closed: impl Fn(&R) -> bool) {
        self.0.retain(|entry| !closed(&entry.reply_to));
    }

    pub fn query_ids(&self) -> Vec<QueryId> {
        // Several replies can wait on the same query, and every listed id is one SQL parameter.
        self.0
            .iter()
            .flat_map(|entry| entry.ids.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn next_deadline(&self) -> Option<Instant> {
        self.0.iter().filter_map(|entry| entry.deadline).min()
    }

    pub fn take_expired(&mut self, now: Instant) -> Vec<R> {
        self.0
            .extract_if(.., |entry| entry.deadline.is_some_and(|d| now >= d))
            .map(|entry| entry.reply_to)
            .collect()
    }

    /// Removes the entries with a met condition or a passed deadline, and returns their replies.
    pub fn release(&mut self, observation: &Observation) -> Vec<(R, Watched)> {
        let mut released = Vec::new();
        for entry in std::mem::take(&mut self.0) {
            match entry.outcome(observation) {
                Some(watched) => released.push((entry.reply_to, watched)),
                None => self.0.push(entry),
            }
        }
        released
    }
}

impl<R> ParkedReply<R> {
    fn outcome(&self, observation: &Observation) -> Option<Watched> {
        let rows = || self.ids.iter().filter_map(|id| observation.queries.get(id));
        // The handler parks only ids from a catalog read, so a missing row belongs to a dropped query that has terminated.
        let all = |accepted: fn(QueryState) -> bool| rows().all(|row| accepted(row.query.state));
        let satisfied = match self.condition {
            Condition::Running => all(|state| state == QueryState::Running || state.is_terminal()),
            Condition::Terminated => all(|state| state.is_terminal()),
            // A fragment starting on an active worker keeps the reply waiting until it runs or terminates.
            Condition::FreshSince(submitted_at) => rows().flat_map(|row| &row.fragments).all(|f| {
                f.current_state.is_terminal()
                    || observation.worker_states.get(&f.worker) != Some(&WorkerState::Active)
                    || (f.current_state == QueryFragmentState::Running
                        && f.last_observed_at.is_some_and(|t| t >= submitted_at))
            }),
        };
        (satisfied || self.deadline.is_some_and(|d| observation.at >= d)).then(|| Watched {
            rows: rows().cloned().collect(),
            expired: !satisfied,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sea_orm::Iterable;
    use std::time::Duration;
    use test_strategy::proptest;

    const ONE_SECOND: Duration = Duration::from_secs(1);

    #[proptest]
    fn releases_by_state(mut row: QueryWithFragments) {
        let id = row.query.id;
        for state in QueryState::iter() {
            row.query.state = state;
            let terminal = matches!(
                state,
                QueryState::Completed | QueryState::Stopped | QueryState::Failed
            );
            for (condition, releases) in [
                (Condition::Running, terminal || state == QueryState::Running),
                (Condition::Terminated, terminal),
            ] {
                let mut parked = ParkedReplies::default();
                parked.park(vec![id], condition, None, ());
                let observation = Observation {
                    at: Instant::now(),
                    queries: HashMap::from([(id, row.clone())]),
                    worker_states: HashMap::new(),
                };
                let released = parked.release(&observation);
                assert_eq!(!released.is_empty(), releases, "{state}");
                assert!(
                    released
                        .iter()
                        .all(|((), watched)| !watched.expired && watched.rows == [row.clone()])
                );
            }
        }
    }

    #[proptest]
    fn needs_every_query(mut running: QueryWithFragments, mut stopped: QueryWithFragments) {
        running.query.state = QueryState::Running;
        stopped.query.state = QueryState::Stopped;
        let (first, second) = (running.query.id, stopped.query.id);
        let mut parked = ParkedReplies::default();
        parked.park(vec![first, second], Condition::Terminated, None, ());
        let mut observation = Observation {
            at: Instant::now(),
            queries: HashMap::from([(first, running), (second, stopped)]),
            worker_states: HashMap::new(),
        };
        assert!(parked.release(&observation).is_empty());

        observation.queries.get_mut(&first).unwrap().query.state = QueryState::Completed;
        assert!(matches!(
            parked.release(&observation).as_slice(),
            [((), Watched { rows, expired: false })] if rows.len() == 2
        ));
    }

    #[proptest]
    fn expires_with_last_rows(mut row: QueryWithFragments) {
        row.query.state = QueryState::Pending;
        let id = row.query.id;
        let deadline = Instant::now() + ONE_SECOND;
        let mut parked = ParkedReplies::default();
        parked.park(vec![id], Condition::Running, Some(deadline), ());
        let mut observation = Observation {
            at: deadline,
            queries: HashMap::from([(id, row.clone())]),
            worker_states: HashMap::new(),
        };
        assert!(matches!(
            parked.release(&observation).as_slice(),
            [((), Watched { rows, expired: true })] if *rows == [row]
        ));

        parked.park(vec![id], Condition::Running, Some(deadline), ());
        observation.queries.get_mut(&id).unwrap().query.state = QueryState::Running;
        assert!(matches!(
            parked.release(&observation).as_slice(),
            [((), Watched { expired: false, .. })]
        ));
    }

    #[proptest]
    fn fresh_by_fragment_and_worker_state(mut row: QueryWithFragments) {
        // A query without fragments is always fresh.
        proptest::prop_assume!(!row.fragments.is_empty());
        let id = row.query.id;
        let submitted_at = Utc::now();
        for worker_state in std::iter::once(None).chain(WorkerState::iter().map(Some)) {
            let worker_states: HashMap<_, _> = row
                .fragments
                .iter()
                .filter_map(|fragment| Some((fragment.worker.clone(), worker_state?)))
                .collect();
            for state in QueryFragmentState::iter() {
                let terminal = matches!(
                    state,
                    QueryFragmentState::Completed
                        | QueryFragmentState::Stopped
                        | QueryFragmentState::Failed
                );
                for (observed_at, fresh) in [
                    (None, false),
                    (Some(submitted_at - chrono::Duration::seconds(1)), false),
                    (Some(submitted_at), state == QueryFragmentState::Running),
                ] {
                    for fragment in &mut row.fragments {
                        fragment.current_state = state;
                        fragment.last_observed_at = observed_at;
                    }
                    let mut parked = ParkedReplies::default();
                    parked.park(vec![id], Condition::FreshSince(submitted_at), None, ());
                    let observation = Observation {
                        at: Instant::now(),
                        queries: HashMap::from([(id, row.clone())]),
                        worker_states: worker_states.clone(),
                    };
                    assert_eq!(
                        !parked.release(&observation).is_empty(),
                        terminal || fresh || worker_state != Some(WorkerState::Active),
                        "{state} observed at {observed_at:?} with worker state {worker_state:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn missing_row_releases() {
        let id = QueryId::new(1);
        for condition in [
            Condition::Running,
            Condition::Terminated,
            Condition::FreshSince(Utc::now()),
        ] {
            let mut parked = ParkedReplies::default();
            parked.park(vec![id], condition, None, ());
            let observation = Observation {
                at: Instant::now(),
                queries: HashMap::new(),
                worker_states: HashMap::new(),
            };
            assert!(matches!(
                parked.release(&observation).as_slice(),
                [((), Watched { rows, expired: false })] if rows.is_empty()
            ));
        }
    }

    #[proptest]
    fn keeps_unready(mut row: QueryWithFragments) {
        row.query.state = QueryState::Running;
        let id = row.query.id;
        let now = Instant::now();
        let (later, sooner) = (now + 5 * ONE_SECOND, now + 2 * ONE_SECOND);
        let mut parked = ParkedReplies::default();
        parked.park(vec![id], Condition::Running, None, "first");
        parked.park(vec![id], Condition::Terminated, Some(later), "later");
        parked.park(vec![id], Condition::Terminated, Some(sooner), "sooner");
        parked.park(vec![id], Condition::Running, None, "second");
        assert_eq!(parked.next_deadline(), Some(sooner));

        let observation = Observation {
            at: now,
            queries: HashMap::from([(id, row)]),
            worker_states: HashMap::new(),
        };
        assert!(matches!(
            parked.release(&observation).as_slice(),
            [("first", _), ("second", _)]
        ));
        assert_eq!(parked.next_deadline(), Some(sooner));
    }

    #[test]
    fn removes_closed_and_expired() {
        let (bounded, unbounded, closed) = (QueryId::new(1), QueryId::new(2), QueryId::new(3));
        let now = Instant::now();
        let deadline = now + ONE_SECOND;
        let mut parked = ParkedReplies::default();
        parked.park(vec![bounded], Condition::Running, Some(deadline), "bounded");
        parked.park(vec![unbounded], Condition::Terminated, None, "unbounded");
        parked.park(vec![closed], Condition::Running, None, "closed");
        parked.discard(|&reply| reply == "closed");
        assert!(parked.take_expired(now).is_empty());
        assert_eq!(parked.take_expired(deadline), ["bounded"]);
        assert_eq!(parked.query_ids(), [unbounded]);
    }

    #[test]
    fn dedups_query_ids() {
        let (one, two) = (QueryId::new(1), QueryId::new(2));
        let mut parked = ParkedReplies::default();
        parked.park(vec![two, one], Condition::Running, None, ());
        parked.park(vec![one], Condition::Terminated, None, ());
        assert_eq!(parked.query_ids(), [one, two]);
    }
}
