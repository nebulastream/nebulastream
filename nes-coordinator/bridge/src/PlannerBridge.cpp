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
#include <utility>
#include <variant>

#include <rfl/json/write.hpp>
#include <rust/cxx.h>

#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Util/Reflection.hpp>
#include <nes-coordinator-bridge/catalog.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <nes-coordinator-bridge/planner.h>
#include <CatalogBridge.hpp>
#include <ErrorHandling.hpp>
#include <SerializableQueryPlan.pb.h>
#include <SqlPlanner.hpp>

namespace NES::Bridge
{
namespace
{
std::unique_ptr<std::string> serializePlan(const LogicalPlan& plan)
{
    return std::make_unique<std::string>(QueryPlanSerializationUtil::serializeQueryPlan(plan).SerializeAsString());
}
}

PlannedStatement PlannerBridge::plan(const PlanningTransaction& transaction, const rust::Str sql) const
{
    const auto defaultHost = mode == WorkerMode::Embedded ? std::optional{Host{std::string{embedded_worker_host()}}} : std::nullopt;
    const auto [statement, globalPlan]
        = SqlPlanner{std::make_shared<CatalogBridge>(transaction), config, defaultHost}.plan(std::string_view{sql});

    return PlannedStatement{
        .statement_json
        = std::visit([](const auto& payload) { return rfl::json::write(*ReflectionContext{}.reflect(payload)); }, statement),
        .global_plan = globalPlan ? serializePlan(*globalPlan) : nullptr,
    };
}

QueryPlacement PlannerBridge::place(const PlanningTransaction& transaction, const rust::Slice<const uint8_t> globalPlan) const
{
    SerializableQueryPlan proto;
    if (!std::in_range<int>(globalPlan.size()) || !proto.ParseFromArray(globalPlan.data(), static_cast<int>(globalPlan.size())))
    {
        throw CannotDeserialize("query plan protobuf is malformed ({} bytes)", globalPlan.size());
    }
    /// The stored plan already specifies a host for each source and sink.
    const auto [fragments, sourceIds, sinkIds] = SqlPlanner{std::make_shared<CatalogBridge>(transaction), config, std::nullopt}.place(
        QueryPlanSerializationUtil::deserializeQueryPlan(proto));

    QueryPlacement placement;
    for (const auto& [host, plan, numOperators] : fragments)
    {
        placement.fragments.push_back({.host_addr = host.getRawValue(), .plan = serializePlan(plan), .num_operators = numOperators});
    }
    std::ranges::transform(sourceIds, std::back_inserter(placement.source_ids), &PhysicalSourceId::getRawValue);
    std::ranges::transform(sinkIds, std::back_inserter(placement.sink_ids), &SinkId::getRawValue);
    return placement;
}
}
