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

//! A network service owns a Tokio runtime, and stopping a runtime blocks.
//! The coordinator can destroy an embedded worker, and with it the worker's network services, inside a Tokio task.

use nes_network::channel::MemCom;
use nes_network::protocol::ThisConnectionIdentifier;
use nes_network::sender::NetworkService;
use std::str::FromStr;
use std::sync::Arc;

fn start_sender(address: &str) -> Arc<NetworkService<MemCom>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let address = ThisConnectionIdentifier::from_str(address).unwrap();
    NetworkService::start(runtime, address, MemCom::new())
}

#[tokio::test]
#[should_panic(expected = "Cannot drop a runtime in a context where blocking is not allowed")]
async fn stopping_a_network_service_inside_a_tokio_task_panics() {
    let service = start_sender("localhost:18001");
    let _ = service.shutdown();
}

#[tokio::test]
async fn stopping_a_network_service_on_another_thread_does_not_panic() {
    let service = start_sender("localhost:18002");
    // The same workaround as `Services::shutdown` in the network bindings: the task still waits for the thread.
    std::thread::scope(|scope| scope.spawn(|| service.shutdown()).join().unwrap()).unwrap();
}
