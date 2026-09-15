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

#include <rust/cxx.h>
#include <QueryOptimizerConfiguration.hpp>

namespace NES::Bridge
{
enum class WorkerMode : uint8_t;
struct PlannedStatement;
struct PlanningTransaction;

/// Holds the optimizer settings for the lifetime of the coordinator.
struct PlannerBridge
{
    /// Uses the request's transaction for catalog access.
    /// Catalog failures propagate as `rust::Error`.
    [[nodiscard]] PlannedStatement plan(const PlanningTransaction& cx, rust::Str sql) const;

    QueryOptimizerConfiguration config;
    /// In embedded mode, a source or sink without a host in its statement gets the host of the embedded worker.
    WorkerMode mode;
};

}
