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

#include <functional>
#include <stop_token>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <QueryManager/QueryManager.hpp>
#include <LocalQuery.hpp>
#include <RegionAssignment.hpp>

namespace NES
{

/// Resolves the submission backend of a worker. Looked up per request, as backends may be rebuilt.
using BackendLookup = std::function<QuerySubmissionBackend&(const Host&)>;

/// Coordinates the stateful checkpoints of one region until `stopToken` is requested. Periodically rolls the epoch of all
/// receiver bridge channels of the region (which starts the checkpoint), then waits until all sender bridge channels of the
/// region completed that epoch.
void runStatefulCheckpointCoordinator(
    const std::stop_token& stopToken,
    RegionAssignment::RegionId region,
    const std::vector<LocalQuery*>& regionQueries,
    const BackendLookup& backendLookup);

}
