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

#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <rust/cxx.h>

#include <SingleNodeWorker.hpp>
#include <StopRequestType.hpp>

namespace NES::Bridge
{

/// One worker that runs inside the process of the coordinator.
/// The Rust side holds it as an opaque handle.
struct WorkerBridge
{
    std::unique_ptr<SingleNodeWorker> worker;
};

/// Rust calls the functions below.
/// A function that fails throws, and Rust receives the failure with its error code.
///
/// Starts a worker from a JSON object of options, each a dotted name with its value as a string,
/// for example `{"worker.query_engine.number_of_worker_threads": "4"}`.
std::unique_ptr<WorkerBridge> start_worker(rust::Str configJson);

/// Checks a worker configuration without starting a worker.
void validate_worker_config(rust::Str configJson);

/// The version of this binary's embedded worker.
/// The call starts no worker, because every worker in this process has the build of this binary.
rust::String worker_version();

/// The two functions below control one query fragment on the worker.
/// Like the calls of the worker's gRPC service, they may run concurrently with each other and with the status call below.
void start_query_fragment(const WorkerBridge& bridge, rust::Slice<const uint8_t> serializedFragment);
void stop_query_fragment(const WorkerBridge& bridge, int64_t id, StopRequestType mode);

/// Returns the serialized `WorkerStatusResponse`, as the worker's gRPC service does for the same request.
std::unique_ptr<std::string> get_worker_status(const WorkerBridge& bridge, uint64_t afterMs);
}
