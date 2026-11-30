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

#include <WorkerBridge.hpp>

#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <nes-coordinator-bridge/worker.h>
#include <rfl/json/read.hpp>
#include <rust/cxx.h>
#include <ErrorHandling.hpp>
#include <SerializableQueryPlan.pb.h>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <SingleNodeWorkerRPCService.pb.h>
#include <Version.hpp>
#include <WorkerStatus.hpp>

/// Makes the workers of this process exchange data through memory (memcom) instead of over the network.
/// The Rust network crate exports the function.
/// C++ calls it, because the Rust code of this bridge would call a different copy of that crate than the copy that the worker uses.
extern void enable_memcom();

namespace NES::Bridge
{
namespace
{
SingleNodeWorkerConfiguration workerConfigFromJson(const rust::Str configJson)
{
    const auto parsed = rfl::json::read<std::unordered_map<std::string, std::string>>(std::string{configJson});
    if (!parsed)
    {
        throw CannotDeserialize("Failed to deserialize config from JSON: {}", parsed.error().what());
    }
    std::vector<LiteralConfigValue> literals;
    literals.reserve(parsed->size());
    for (const auto& [key, value] : *parsed)
    {
        literals.push_back(parseConfigEntry(key, value));
    }
    auto config = resolveConfiguration<SingleNodeWorkerConfiguration>(createConfigLiteralSchema(std::move(literals)));
    if (!config)
    {
        throw InvalidConfigParameter("{}", config.error());
    }
    return std::move(*config);
}
}

std::unique_ptr<WorkerBridge> start_worker(const rust::Str configJson)
{
    const auto config = workerConfigFromJson(configJson);
    /// All workers of this process share one network layer, so the first start switches memcom on for all of them.
    static std::once_flag memcom;
    std::call_once(memcom, ::enable_memcom);
    return std::make_unique<WorkerBridge>(std::make_unique<SingleNodeWorker>(config));
}

void validate_worker_config(const rust::Str configJson)
{
    workerConfigFromJson(configJson);
}

rust::String worker_version()
{
    return versionInfo(SingleNodeWorkerBinaryName).getRawValue();
}

void start_query_fragment(const WorkerBridge& bridge, const rust::Slice<const uint8_t> serializedFragment)
{
    SerializableQueryPlan proto;
    if (!proto.ParseFromArray(serializedFragment.data(), static_cast<int>(serializedFragment.size())))
    {
        throw CannotDeserialize("query plan protobuf is malformed ({} bytes)", serializedFragment.size());
    }
    unwrapOrThrow(bridge.worker->startQuery(QueryPlanSerializationUtil::deserializeQueryPlan(proto)));
}

void stop_query_fragment(const WorkerBridge& bridge, const int64_t id)
{
    unwrapOrThrow(bridge.worker->stopQuery(QueryId{id}));
}

std::unique_ptr<std::string> get_worker_status(const WorkerBridge& bridge, const uint64_t afterMs)
{
    WorkerStatusResponse response;
    serializeWorkerStatus(
        bridge.worker->getWorkerStatus(std::chrono::system_clock::time_point{std::chrono::milliseconds{afterMs}}), &response);
    return std::make_unique<std::string>(response.SerializeAsString());
}

}
