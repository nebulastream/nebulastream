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

/// The statement is sent to the coordinator as JSON.
struct PlanOutput
{
    CoordinatorStatement statement;
    /// An existing query keeps its original plan when CREATE QUERY specifies IF NOT EXISTS.
    std::optional<LogicalPlan> globalPlan;
};

/// The catalog needs the IDs of the network connectors that placement adds to the query.
struct QueryPlacement
{
    std::vector<PlannedQueryFragment> fragments;
    std::vector<PhysicalSourceId> sourceIds;
    std::vector<SinkId> sinkIds;
};

class SqlPlanner
{
public:
    explicit SqlPlanner(
        const std::shared_ptr<Catalog>& catalog, QueryOptimizerConfiguration optimizerConfig, std::optional<Host> defaultHost);

    [[nodiscard]] PlanOutput plan(std::string_view sql) const;
    /// Each placement uses the current topology and available worker capacity.
    [[nodiscard]] QueryPlacement place(LogicalPlan globalPlan) const;

private:
    StatementBinder binder;
    std::shared_ptr<Catalog> catalog;
    QueryOptimizer optimizer;
};

}
