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

//! Tests of the fake worker against the real worker's contract with the controller.

use crate::worker::{FragmentState, WorkerService, extract_fragment_id};
use controller::worker_client::remote::worker_rpc_service::nes::{
    SerializableQueryId, SerializableQueryPlan,
};
use controller::worker_client::remote::worker_rpc_service::worker_rpc_service_server::WorkerRpcService;
use controller::worker_client::remote::worker_rpc_service::{
    StartQueryRequest, StopQueryRequest, WorkerStatusRequest,
};
use libtest_mimic::Trial;
use madsim::Config;
use madsim::runtime::Runtime;
use std::time::Duration;
use tonic::{Code, Request};

const SEEDS: u64 = 32;

pub fn build_trials() -> Vec<Trial> {
    vec![
        build_trial("worker::lists_by_state", lists_by_state),
        build_trial("worker::rejects_invalid_requests", rejects_invalid_requests),
    ]
}

fn build_trial(name: &str, test: fn()) -> Trial {
    Trial::test(format!("unit::{name}"), move || {
        test();
        Ok(())
    })
}

const FRAGMENT: i64 = 7;
/// Longer than the fake worker's start and running delays together, and longer than its stop delay,
/// so every pending state change has happened.
const SETTLE_TIME: Duration = Duration::from_secs(13);

async fn start_fragment(worker: &WorkerService, id: i64) -> Result<(), Code> {
    worker
        .start_query(Request::new(StartQueryRequest {
            query_plan: Some(SerializableQueryPlan {
                query_id: Some(SerializableQueryId { id }),
                ..Default::default()
            }),
        }))
        .await
        .map(|_| ())
        .map_err(|status| status.code())
}

async fn stop_fragment(worker: &WorkerService, id: i64) -> Result<(), Code> {
    worker
        .stop_query(Request::new(StopQueryRequest {
            query_id: Some(SerializableQueryId { id }),
            ..Default::default()
        }))
        .await
        .map(|_| ())
        .map_err(|status| status.code())
}

/// Returns the active fragments with their running time, and the stopped fragments with their stop time.
async fn list_fragments(
    worker: &WorkerService,
    after: u64,
) -> (Vec<(i64, Option<u64>)>, Vec<(i64, u64)>) {
    let status = worker
        .request_status(Request::new(WorkerStatusRequest {
            after_unix_timestamp_in_milli_seconds: after,
        }))
        .await
        .unwrap()
        .into_inner();
    let active = status
        .active_queries
        .into_iter()
        .map(|q| {
            (
                extract_fragment_id(q.query_id.as_ref()),
                q.started_unix_timestamp_in_milli_seconds,
            )
        })
        .collect();
    let terminated = status
        .terminated_queries
        .into_iter()
        .map(|q| {
            (
                extract_fragment_id(q.query_id.as_ref()),
                q.terminated_unix_timestamp_in_milli_seconds,
            )
        })
        .collect();
    (active, terminated)
}

/// Polls the fragment every 250 ms for 16 s and stops it at 13 s, the settle time, so every seed observes Running and then Stopped.
fn lists_by_state() {
    for seed in 0..SEEDS {
        Runtime::with_seed_and_config(seed, Config::default()).block_on(async {
            let worker = WorkerService::default();
            start_fragment(&worker, FRAGMENT).await.unwrap();
            let mut seen = Vec::new();
            for tick in 0..64 {
                if tick == 52 {
                    stop_fragment(&worker, FRAGMENT).await.unwrap();
                }
                let (state, running_at, stopped_at) = {
                    let fragments = worker.fragments.read().unwrap();
                    let fragment = &fragments[&FRAGMENT];
                    (fragment.state, fragment.running_at, fragment.stopped_at)
                };
                let listed = list_fragments(&worker, 0).await;
                match state {
                    FragmentState::Registered | FragmentState::Started => {
                        assert_eq!(listed, (vec![(FRAGMENT, None)], vec![]), "seed {seed}");
                    }
                    FragmentState::Running => {
                        let running = running_at.unwrap();
                        let expected = (vec![(FRAGMENT, Some(running))], vec![]);
                        assert_eq!(listed, expected, "seed {seed}");
                        assert_eq!(
                            list_fragments(&worker, running + 1).await,
                            expected,
                            "seed {seed}"
                        );
                    }
                    FragmentState::Stopped => {
                        let stop = stopped_at.unwrap();
                        assert_eq!(listed, (vec![], vec![(FRAGMENT, stop)]), "seed {seed}");
                        assert_eq!(list_fragments(&worker, stop).await, listed, "seed {seed}");
                        assert_eq!(
                            list_fragments(&worker, stop + 1).await,
                            (vec![], vec![]),
                            "seed {seed}"
                        );
                    }
                }
                seen.push(state);
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            seen.dedup();
            assert_eq!(
                seen.first(),
                Some(&FragmentState::Registered),
                "seed {seed}"
            );
            assert!(
                seen.ends_with(&[FragmentState::Running, FragmentState::Stopped]),
                "seed {seed}: {seen:?}"
            );
            assert!(seen.is_sorted(), "seed {seed}: {seen:?}");
        });
    }
}

fn rejects_invalid_requests() {
    for seed in 0..SEEDS {
        Runtime::with_seed_and_config(seed, Config::default()).block_on(async {
            let worker = WorkerService::default();
            assert_eq!(stop_fragment(&worker, FRAGMENT).await, Err(Code::NotFound));
            assert_eq!(list_fragments(&worker, 0).await, (vec![], vec![]));

            start_fragment(&worker, FRAGMENT).await.unwrap();
            assert_eq!(
                start_fragment(&worker, FRAGMENT).await,
                Err(Code::AlreadyExists)
            );

            stop_fragment(&worker, FRAGMENT).await.unwrap();
            tokio::time::sleep(SETTLE_TIME).await;
            assert_eq!(
                start_fragment(&worker, FRAGMENT).await,
                Err(Code::AlreadyExists)
            );

            tokio::time::sleep(SETTLE_TIME).await;
            let (active, terminated) = list_fragments(&worker, 0).await;
            assert!(active.is_empty(), "seed {seed}");
            assert!(
                matches!(terminated.as_slice(), [(FRAGMENT, _)]),
                "seed {seed}"
            );
            assert_eq!(stop_fragment(&worker, FRAGMENT).await, Ok(()));
        });
    }
}
