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

#include <Serialization/QueryPlanSerializationUtil.hpp>

#include <cstdint>
#include <memory>
#include <ranges>
#include <span>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/BinaryStore.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <rfl/Generic.hpp>
#include <ErrorHandling.hpp>
#include <SerializableQueryId.pb.h>
#include <SerializableQueryPlan.pb.h>

namespace NES
{

SerializableQueryPlan QueryPlanSerializationUtil::serializeQueryPlan(const LogicalPlan& queryPlan)
{
    INVARIANT(queryPlan.getRootOperators().size() == 1, "Query plan should currently have only one root operator");
    const auto rootOperator = queryPlan.getRootOperators().front();

    SerializableQueryPlan serializableQueryPlan;
    *serializableQueryPlan.mutable_queryid() = serializeQueryId(queryPlan.getQueryId());
    const auto sharedPointerState = std::make_shared<SharedPointerSerializationState>();
    const auto blobStore = std::make_shared<BinaryStore>();
    const auto blobWriter = std::static_pointer_cast<BlobWriter>(blobStore);
    const ReflectionContext context{sharedPointerState, blobWriter};
    const auto rootRefId = context.unreflect<int64_t>(context.reflect(rootOperator));
    for (const auto& [id, serializedValue] : sharedPointerState->getDefinitions())
    {
        serializableQueryPlan.mutable_sharedobjects()->emplace(id, serializedValue);
    }
    for (const auto& blob : blobStore->entries())
    {
        serializableQueryPlan.add_blobs(blob.view().data(), blob.size);
    }
    serializableQueryPlan.add_rootoperatorids(rootRefId);
    return serializableQueryPlan;
}

LogicalPlan QueryPlanSerializationUtil::deserializeQueryPlan(const SerializableQueryPlan& serializedQueryPlan)
{
    const auto sharedPointerState = std::make_shared<SharedPointerDeserializationState>();
    sharedPointerState->addDefinitions(serializedQueryPlan.sharedobjects());
    const auto blobs = serializedQueryPlan.blobs() | std::views::transform([](const auto& blob) { return std::as_bytes(std::span{blob}); })
        | std::ranges::to<std::vector>();
    const auto blobStore = std::make_shared<BinaryStore>(blobs);
    const auto blobReader = std::static_pointer_cast<BlobReader>(blobStore);
    const ReflectionContext context{sharedPointerState, blobReader};

    if (serializedQueryPlan.rootoperatorids().empty())
    {
        throw CannotDeserialize("Query Plan has no root operator(s)!");
    }
    std::vector<LogicalOperator> rootOperators;
    rootOperators.reserve(static_cast<size_t>(serializedQueryPlan.rootoperatorids_size()));
    for (const auto rootId : serializedQueryPlan.rootoperatorids())
    {
        rootOperators.push_back(context.unreflect<LogicalOperator>(Reflected{rfl::Generic{rootId}}));
    }

    if (rootOperators.size() != 1)
    {
        throw CannotDeserialize("Plan contains multiple root operators!");
    }

    auto sinkOpt = rootOperators.at(0).tryGetAs<SinkLogicalOperator>();
    if (!sinkOpt)
    {
        throw CannotDeserialize("Plan root has to be a sink, but got {} from\n{}", rootOperators.at(0), serializedQueryPlan.DebugString());
    }
    auto sink = std::move(sinkOpt).value();

    if (sink->getChildren().empty())
    {
        throw CannotDeserialize("Sink has no children! From\n{}", serializedQueryPlan.DebugString());
    }

    if (not sink->getSinkDescriptor())
    {
        throw CannotDeserialize("Sink has no descriptor!");
    }

    rootOperators = std::vector<LogicalOperator>{sink};

    /// A plan without a query id is read as the invalid id, which is the default value of the field.
    return LogicalPlan(deserializeQueryId(serializedQueryPlan.queryid()), std::move(rootOperators));
}

SerializableQueryId QueryPlanSerializationUtil::serializeQueryId(const QueryId& queryId)
{
    SerializableQueryId proto;
    proto.set_id(queryId.getRawValue());
    return proto;
}

QueryId QueryPlanSerializationUtil::deserializeQueryId(const SerializableQueryId& proto)
{
    return QueryId{proto.id()};
}
}
