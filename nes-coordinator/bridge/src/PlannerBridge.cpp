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

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

#include <Identifiers/Identifiers.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Util/Reflection.hpp>
#include <nes-coordinator-bridge/catalog.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <nes-coordinator-bridge/planner.h>
#include <rfl/json/write.hpp>
#include <rust/cxx.h>
#include <CatalogBridge.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SqlPlanner.hpp>

namespace NES::Bridge
{
PlannedStatement PlannerBridge::plan(const PlanningTransaction& cx, const rust::Str sql) const
{
    const auto defaultHost = mode == WorkerMode::Embedded ? std::optional{Host{std::string{embedded_worker_host()}}} : std::nullopt;
    const auto [statement, globalPlan, fragments]
        = SqlPlanner{std::make_shared<CatalogBridge>(cx, defaultHost), config, defaultHost}.plan(std::string_view{sql});

    rust::Vec<PlannedQueryFragment> serializedFragments;
    for (const auto& [host, plan, numOperators] : fragments)
    {
        serializedFragments.push_back(
            PlannedQueryFragment{
                .host_addr = host.getRawValue(),
                .plan = std::make_unique<std::string>(QueryPlanSerializationUtil::serializeQueryPlan(plan).SerializeAsString()),
                .num_operators = numOperators,
            });
    }
    return PlannedStatement{
        .statement_json
        = std::visit([](const auto& payload) { return rfl::json::write(*ReflectionContext{}.reflect(payload)); }, statement),
        .global_plan = std::make_unique<std::string>(
            globalPlan ? QueryPlanSerializationUtil::serializeQueryPlan(*globalPlan).SerializeAsString() : std::string{}),
        .fragments = std::move(serializedFragments),
    };
}
}
