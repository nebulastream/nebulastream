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
#include <optional>
#include <string_view>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>
#include <SQLQueryParser/StatementBinder.hpp>
#include <Catalog.hpp>
#include <CoordinatorStatement.hpp>
#include <QueryOptimizer.hpp>
#include <QueryOptimizerConfiguration.hpp>

namespace NES
{

/// The part of a query that runs on one worker.
struct PlannedQueryFragment
{
    Host host;
    LogicalPlan plan;
    /// Counts against the operator capacity of the worker.
    /// Sources and sinks are not counted.
    int32_t numOperators;
};

/// The planner's output for one SQL statement.
/// The statement is sent to the coordinator as JSON.
struct PlanOutput
{
    CoordinatorStatement statement;
    /// The optimized plan before placement, kept so that the query can be placed again.
    /// Only filled for a new query.
    std::optional<LogicalPlan> globalPlan;
};

/// The result of placing a query on the workers.
/// The fragments are sent to the coordinator as protobuf bytes in the worker's format, because the coordinator never reads them.
struct QueryPlacement
{
    std::vector<PlannedQueryFragment> fragments;
    std::vector<PhysicalSourceId> sourceIds;
    std::vector<SinkId> sinkIds;
};

/// Turns one SQL statement into a coordinator statement, and places queries on the workers.
class SqlPlanner
{
public:
    explicit SqlPlanner(
        const std::shared_ptr<Catalog>& catalog, QueryOptimizerConfiguration optimizerConfig, std::optional<Host> defaultHost);

    [[nodiscard]] PlanOutput plan(std::string_view sql) const;
    /// Uses the workers and capacities at the time of the call, so the same plan can get a different placement each time.
    [[nodiscard]] QueryPlacement place(LogicalPlan globalPlan) const;

private:
    StatementBinder binder;
    std::shared_ptr<Catalog> catalog;
    QueryOptimizer optimizer;
};

}
