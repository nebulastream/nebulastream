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

use super::CreateWorker;
use crate::name::WorkerName;
use crate::worker::endpoint::{self, NetworkAddr};
use proptest::collection::{SizeRange, vec};
use proptest::option;
use proptest::prelude::*;

impl Arbitrary for CreateWorker {
    type Parameters = ();
    fn arbitrary_with(_: Self::Parameters) -> Self::Strategy {
        (
            any::<WorkerName>(),
            any::<NetworkAddr>(),
            1024..65535u16,
            option::of(0..=1024i32),
        )
            .prop_map(|(name, host_addr, data_port, max_operators)| {
                // The schema rejects a worker with equal host and data addresses.
                // Generated ports are at most 65534, so the next port is still a valid u16.
                let data_port = if data_port == host_addr.port() {
                    data_port + 1
                } else {
                    data_port
                };
                let data_addr = NetworkAddr::new(host_addr.host(), data_port)
                    .expect("proptest inputs are non-empty / non-zero");
                CreateWorker {
                    name,
                    host_addr: Some(host_addr),
                    data_addr,
                    max_operators,
                    peers: vec![],
                    config: Default::default(),
                    if_not_exists: false,
                }
            })
            .boxed()
    }

    type Strategy = BoxedStrategy<Self>;
}

impl CreateWorker {
    pub(crate) fn topology(nodes: impl Into<SizeRange>) -> BoxedStrategy<Vec<CreateWorker>> {
        vec((option::of(0..=1024i32), any::<u32>()), nodes)
            .prop_map(|rows| {
                // The addresses start at .2, because the coordinator has .1.
                let at = |i: usize, port| {
                    NetworkAddr::new(format!("192.168.1.{}", i + 2), port)
                        .expect("synthetic test address")
                };
                let name = |i: usize| {
                    format!("worker-{}", i + 1)
                        .parse()
                        .expect("synthetic worker name")
                };
                let workers = rows.iter().enumerate();
                workers
                    .map(|(i, &(max_operators, links))| CreateWorker {
                        name: name(i),
                        host_addr: Some(at(i, endpoint::DEFAULT_HOST_PORT)),
                        data_addr: at(i, endpoint::DEFAULT_DATA_PORT),
                        max_operators,
                        // Each worker draws a 32-bit mask, and bit j of the mask links the worker to worker j.
                        // E.g. the mask 0b0101 links a worker to workers 0 and 2.
                        // A mask needs no strategy that depends on the number of workers, unlike a random subset of their addresses.
                        // Proptest shrinks the mask toward 0, i.e. toward a topology without links.
                        // A shift by 32 or more overflows, so the strategy supports at most 32 workers.
                        // The catalog rejects a link from a worker to itself, so the worker skips its own bit.
                        peers: (0..rows.len())
                            .filter(|&j| j != i && links >> j & 1 == 1)
                            .map(name)
                            .collect(),
                        config: Default::default(),
                        if_not_exists: false,
                    })
                    .collect()
            })
            .boxed()
    }
}
