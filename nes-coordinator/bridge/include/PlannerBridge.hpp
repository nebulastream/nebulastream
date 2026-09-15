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

#include <optional>

#include <Identifiers/Identifiers.hpp>
#include <rust/cxx.h>
#include <QueryOptimizerConfiguration.hpp>

namespace NES::Bridge
{
struct PlannedStatement;
struct PlanningTransaction;

/// Holds the optimizer settings for the lifetime of the coordinator.
class PlannerBridge
{
public:
    PlannerBridge(QueryOptimizerConfiguration config, std::optional<Host> defaultHost);

    /// Uses the request's transaction for catalog access. Catalog failures propagate as rust::Error.
    [[nodiscard]] PlannedStatement plan(const PlanningTransaction& ctx, rust::Str sql) const;

private:
    const QueryOptimizerConfiguration config;
    const std::optional<Host> defaultHost;
};

}
