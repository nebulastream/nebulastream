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

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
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
#include <ErrorHandling.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SerializableQueryPlan.pb.h>
#include <SqlPlanner.hpp>

namespace NES::Bridge
{
PlannedStatement PlannerBridge::plan(const PlanningTransaction& cx, const rust::Str sql) const
{
    const auto defaultHost = mode == WorkerMode::Embedded ? std::optional{Host{std::string{embedded_worker_host()}}} : std::nullopt;
    const auto [statement, globalPlan] = SqlPlanner{std::make_shared<CatalogBridge>(cx), config, defaultHost}.plan(std::string_view{sql});

    return PlannedStatement{
        .statement_json
        = std::visit([](const auto& payload) { return rfl::json::write(*ReflectionContext{}.reflect(payload)); }, statement),
        .global_plan = globalPlan
            ? std::make_unique<std::string>(QueryPlanSerializationUtil::serializeQueryPlan(*globalPlan).SerializeAsString())
            : nullptr,
    };
}

QueryPlacement PlannerBridge::place(const PlanningTransaction& cx, const rust::Slice<const uint8_t> globalPlan) const
{
    SerializableQueryPlan proto;
    if (!proto.ParseFromArray(globalPlan.data(), static_cast<int>(globalPlan.size())))
    {
        throw CannotDeserialize("query plan protobuf is malformed ({} bytes)", globalPlan.size());
    }
    /// No default host, because the sources and sinks of a stored plan already have one.
    const auto [fragments, sourceIds, sinkIds] = SqlPlanner{std::make_shared<CatalogBridge>(cx), config, std::nullopt}.place(
        QueryPlanSerializationUtil::deserializeQueryPlan(proto));

    QueryPlacement placement;
    for (const auto& [host, plan, numOperators] : fragments)
    {
        placement.fragments.push_back(
            PlannedQueryFragment{
                .host_addr = host.getRawValue(),
                .plan = std::make_unique<std::string>(QueryPlanSerializationUtil::serializeQueryPlan(plan).SerializeAsString()),
                .num_operators = numOperators,
            });
    }
    std::ranges::transform(sourceIds, std::back_inserter(placement.source_ids), &PhysicalSourceId::getRawValue);
    std::ranges::transform(sinkIds, std::back_inserter(placement.sink_ids), &SinkId::getRawValue);
    return placement;
}
}
