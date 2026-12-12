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

//! The policy for a worker's fragments, without I/O.
//!
//! A fragment's row only moves forward through its states:
//!
//! ```text
//! Pending ──▶ Started ──▶ Running ──▶ Completed | Stopped | Failed
//! ```
//!
//! A status shows only the latest state of a fragment, so a row can skip states,
//! e.g. a fragment that compiled and finished between two statuses goes from Pending straight to Completed.

use crate::status::{WorkerFragmentState, WorkerStatus, to_datetime};
use model::identifier::QueryFragmentId;
use model::query::query_fragment::{
    DesiredQueryFragmentState, ManagedFragment, QueryFragmentState, QueryFragmentTransition,
};
use model::query::query_state::StopMode::{self, Hard};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Correction {
    Start(QueryFragmentId),
    Stop(QueryFragmentId, StopMode),
    ReportMissingStopMode(QueryFragmentId),
    Record(QueryFragmentId, QueryFragmentTransition),
}

/// Returns the starts, stops and catalog writes that bring the worker in line with its managed rows.
/// Include every non-terminal row for this worker.
/// Any other active fragment gets a hard stop because its peers may already be gone.
/// Returns a record only for a state ahead of the row's state, so a late or reordered status never moves a row back.
pub(crate) fn reconcile(status: &WorkerStatus, managed: &[ManagedFragment]) -> Vec<Correction> {
    let mut corrections = Vec::new();
    for row in managed {
        let should_stop = row.desired_state == DesiredQueryFragmentState::Stopped;
        let actual_state = match status.fragments.get(&row.id) {
            Some(fragment) => fragment.clone(),
            // The worker does not list the fragment, so the status time becomes its stop time.
            // A start that is still in flight can reach the worker afterwards, and a later round then stops the fragment as unmanaged.
            None if should_stop => WorkerFragmentState::Terminated {
                start: None,
                stop: to_datetime(status.until),
                error: None,
            },
            // A termination stays listed until it is recorded,
            // so the worker never accepted the fragment or has lost it, e.g. after a restart.
            None => {
                corrections.push(Correction::Start(row.id));
                continue;
            }
        };
        let live = !matches!(actual_state, WorkerFragmentState::Terminated { .. });
        let transition = match actual_state {
            WorkerFragmentState::Started => (row.current_state < QueryFragmentState::Started)
                .then_some(QueryFragmentTransition::Started),
            WorkerFragmentState::Running { start } => (row.current_state
                < QueryFragmentState::Running)
                .then_some(QueryFragmentTransition::Running {
                    start_timestamp: start,
                }),
            WorkerFragmentState::Terminated {
                start: start_timestamp,
                stop: stop_timestamp,
                error,
            } => Some(match error {
                Some(error) => QueryFragmentTransition::Failed {
                    start_timestamp,
                    stop_timestamp,
                    error,
                },
                None if should_stop => QueryFragmentTransition::Stopped {
                    start_timestamp,
                    stop_timestamp,
                },
                None => QueryFragmentTransition::Completed {
                    start_timestamp,
                    stop_timestamp,
                },
            }),
        };
        corrections.extend(transition.map(|transition| Correction::Record(row.id, transition)));
        if live && should_stop {
            let mode = row.stop_mode.unwrap_or_else(|| {
                corrections.push(Correction::ReportMissingStopMode(row.id));
                Hard
            });
            corrections.push(Correction::Stop(row.id, mode));
        }
    }
    let orphans = status.fragments.iter().filter(|(id, fragment)| {
        !matches!(fragment, WorkerFragmentState::Terminated { .. })
            && !managed.iter().any(|row| row.id == **id)
    });
    corrections.extend(orphans.map(|(id, _)| Correction::Stop(*id, Hard)));
    corrections
}

#[cfg(test)]
mod tests {
    use super::*;
    use Correction::{Record, ReportMissingStopMode, Start, Stop};
    use DesiredQueryFragmentState::{Completed as DesiredCompleted, Stopped as DesiredStopped};
    use QueryFragmentState::{Pending, Running, Started};
    use StopMode::Graceful;
    use model::query::query_fragment::QueryFragmentError;

    /// The rows of the correction table in the controller README for a fragment with a catalog row.
    #[test]
    fn correction_table() {
        let id = QueryFragmentId::new(1);
        let (start, stop, until) = (to_datetime(1), to_datetime(2), 3);
        let complete = (DesiredCompleted, None);
        let graceful = (DesiredStopped, Some(Graceful));
        let hard = (DesiredStopped, Some(Hard));
        let started = || Some(WorkerFragmentState::Started);
        let running = || Some(WorkerFragmentState::Running { start });
        let terminated = |error| {
            Some(WorkerFragmentState::Terminated {
                start: Some(start),
                stop,
                error,
            })
        };
        let error = QueryFragmentError::Transport { msg: String::new() };
        let cases = [
            (Running, complete, None, vec![Start(id)]),
            (
                Started,
                graceful,
                None,
                vec![Record(
                    id,
                    QueryFragmentTransition::Stopped {
                        start_timestamp: None,
                        stop_timestamp: to_datetime(until),
                    },
                )],
            ),
            (Started, complete, started(), vec![]),
            (Running, complete, started(), vec![]),
            (Running, (DesiredCompleted, Some(Hard)), running(), vec![]),
            (
                Started,
                complete,
                running(),
                vec![Record(
                    id,
                    QueryFragmentTransition::Running {
                        start_timestamp: start,
                    },
                )],
            ),
            (
                Pending,
                graceful,
                started(),
                vec![
                    Record(id, QueryFragmentTransition::Started),
                    Stop(id, Graceful),
                ],
            ),
            (
                Running,
                complete,
                terminated(None),
                vec![Record(
                    id,
                    QueryFragmentTransition::Completed {
                        start_timestamp: Some(start),
                        stop_timestamp: stop,
                    },
                )],
            ),
            (
                Running,
                hard,
                terminated(None),
                vec![Record(
                    id,
                    QueryFragmentTransition::Stopped {
                        start_timestamp: Some(start),
                        stop_timestamp: stop,
                    },
                )],
            ),
            (
                Pending,
                graceful,
                terminated(Some(error.clone())),
                vec![Record(
                    id,
                    QueryFragmentTransition::Failed {
                        start_timestamp: Some(start),
                        stop_timestamp: stop,
                        error,
                    },
                )],
            ),
        ];
        for (current_state, (desired_state, stop_mode), fragment, expected) in cases {
            let status = WorkerStatus {
                fragments: fragment.iter().map(|f| (id, f.clone())).collect(),
                until,
            };
            let managed = [ManagedFragment {
                id,
                current_state,
                desired_state,
                stop_mode,
            }];
            assert_eq!(
                reconcile(&status, &managed),
                expected,
                "{current_state:?} {desired_state:?} {stop_mode:?} {fragment:?}"
            );
        }
    }

    #[test]
    fn stop_modes_for_managed_and_unmanaged_fragments() {
        let [missing, graceful, hard, starting, running, finished] =
            [1, 2, 3, 4, 5, 6].map(QueryFragmentId::new);
        let start = to_datetime(1);
        let live = WorkerFragmentState::Running { start };
        let terminated = WorkerFragmentState::Terminated {
            start: Some(start),
            stop: to_datetime(2),
            error: None,
        };
        let status = WorkerStatus {
            fragments: [
                (missing, live.clone()),
                (graceful, live.clone()),
                (hard, live.clone()),
                (starting, WorkerFragmentState::Started),
                (running, live),
                (finished, terminated),
            ]
            .into(),
            until: 2,
        };
        let managed = [
            (missing, None),
            (graceful, Some(Graceful)),
            (hard, Some(Hard)),
        ]
        .map(|(id, stop_mode)| ManagedFragment {
            id,
            current_state: Running,
            desired_state: DesiredStopped,
            stop_mode,
        });
        assert_eq!(
            reconcile(&status, &managed),
            [
                ReportMissingStopMode(missing),
                Stop(missing, Hard),
                Stop(graceful, Graceful),
                Stop(hard, Hard),
                Stop(starting, Hard),
                Stop(running, Hard),
            ]
        );
    }
}
