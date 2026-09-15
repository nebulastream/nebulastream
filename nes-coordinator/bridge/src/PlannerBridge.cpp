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

#include <PlannerBridge.hpp>

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <variant>

#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Util/Reflection.hpp>
#include <cpptrace/from_current.hpp>
#include <nes-coordinator-bridge/catalog.h>
#include <nes-coordinator-bridge/planner.h>
#include <rfl/json/write.hpp>
#include <rust/cxx.h>
#include <BridgeError.hpp>
#include <CatalogBridge.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SqlPlanner.hpp>

namespace NES::Bridge
{
namespace
{
/// The coordinator stores each plan and sends a fragment's plan to the worker unchanged.
/// It never reads a plan, so the plans are passed as the protobuf bytes that the worker takes.
rust::Vec<uint8_t> serialize(const LogicalPlan& plan)
{
    /// The string is only a byte container for the binary protobuf encoding.
    const auto bytes = QueryPlanSerializationUtil::serializeQueryPlan(plan).SerializeAsString();
    rust::Vec<uint8_t> planBytes;
    planBytes.reserve(bytes.size());
    for (const auto byte : bytes)
    {
        planBytes.push_back(static_cast<uint8_t>(byte));
    }
    return planBytes;
}
}

PlannerBridge::PlannerBridge(QueryOptimizerConfiguration config, std::optional<Host> defaultHost)
    : config{std::move(config)}, defaultHost{std::move(defaultHost)}
{
}

PlannedStatement PlannerBridge::plan(const PlanningTransaction& ctx, const rust::Str sql) const
{
    CPPTRACE_TRY
    {
        const auto [statement, globalPlan, fragments]
            = SqlPlanner{std::make_shared<CatalogBridge>(ctx), config, defaultHost}.plan(std::string{sql});

        rust::Vec<PlannedQueryFragment> serializedFragments;
        for (const auto& [host, plan, numOperators] : fragments)
        {
            serializedFragments.push_back(
                PlannedQueryFragment{
                    .host_addr = rust::String{host.getRawValue()},
                    .plan = serialize(plan),
                    .num_operators = numOperators,
                });
        }
        return PlannedStatement{
            .error = {},
            .statement_json = std::visit(
                [](const auto& payload) { return rust::String{rfl::json::write(*ReflectionContext{}.reflect(payload))}; }, statement),
            .global_plan = globalPlan.transform(serialize).value_or(rust::Vec<uint8_t>{}),
            .fragments = std::move(serializedFragments),
        };
    }
    CPPTRACE_CATCH(const Exception& error)
    {
        PlannedStatement failed{};
        failed.error = toBridgeError(error);
        return failed;
    }
    std::unreachable();
}
}
