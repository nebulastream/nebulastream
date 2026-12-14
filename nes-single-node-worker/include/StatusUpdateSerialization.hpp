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

#include <chrono>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerRPCService.pb.h>

namespace NES
{

/// Fills update with a heartbeat that lists the state changes in [after, until).
/// An empty changes still gives a heartbeat, which tells the coordinator that the worker is alive.
void serializeHeartbeat(
    std::chrono::system_clock::time_point after,
    std::chrono::system_clock::time_point until,
    const std::vector<std::pair<QueryId, QueryStatusChange>>& changes,
    WorkerStatusUpdate* update);

/// Fills update with the full state: the state of every query on the worker at until.
void serializeFullState(
    std::chrono::system_clock::time_point until, const std::vector<LocalQueryStatusSnapshot>& queries, WorkerStatusUpdate* update);

}