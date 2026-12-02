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
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Util/Reflection.hpp>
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
    return serializeQueryPlan(queryPlan, ReflectionContext{std::make_shared<SharedPointerSerializationState>()});
}

SerializableQueryPlan QueryPlanSerializationUtil::serializeQueryPlan(const LogicalPlan& queryPlan, const ReflectionContext& context)
{
    INVARIANT(queryPlan.getRootOperators().size() == 1, "Query plan should currently have only one root operator");
    const auto rootOperator = queryPlan.getRootOperators().front();

    SerializableQueryPlan serializableQueryPlan;
    if (queryPlan.getQueryId().isValid())
    {
        *serializableQueryPlan.mutable_queryid() = serializeQueryId(queryPlan.getQueryId());
    }
    const auto sharedPointerState = context.tryGet<std::shared_ptr<SharedPointerSerializationState>>();
    if (!sharedPointerState || !*sharedPointerState)
    {
        throw CannotSerialize("Shared pointer serialization state must not be null");
    }
    const auto rootRefId = context.unreflect<int64_t>(context.reflect(rootOperator));
    for (const auto& [id, serializedValue] : (*sharedPointerState)->getDefinitions())
    {
        serializableQueryPlan.mutable_sharedobjects()->emplace(id, serializedValue);
    }
    serializableQueryPlan.add_rootoperatorids(rootRefId);
    return serializableQueryPlan;
}

LogicalPlan QueryPlanSerializationUtil::deserializeQueryPlan(const SerializableQueryPlan& serializedQueryPlan)
{
    return deserializeQueryPlan(serializedQueryPlan, ReflectionContext{std::make_shared<SharedPointerDeserializationState>()});
}

LogicalPlan
QueryPlanSerializationUtil::deserializeQueryPlan(const SerializableQueryPlan& serializedQueryPlan, const ReflectionContext& context)
{
    const auto sharedPointerState = context.tryGet<std::shared_ptr<SharedPointerDeserializationState>>();
    if (!sharedPointerState || !*sharedPointerState)
    {
        throw CannotDeserialize("Shared pointer deserialization state must not be null");
    }
    (*sharedPointerState)->addDefinitions(serializedQueryPlan.sharedobjects());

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

    auto queryId = INVALID_QUERY_ID;
    if (serializedQueryPlan.has_queryid())
    {
        queryId = deserializeQueryId(serializedQueryPlan.queryid());
    }
    return LogicalPlan(queryId, std::move(rootOperators));
}

NES::SerializableQueryId QueryPlanSerializationUtil::serializeQueryId(const QueryId& queryId)
{
    NES::SerializableQueryId proto;
    proto.set_local_query_id(queryId.getLocalQueryId().getRawValue());
    proto.set_distributed_query_id(queryId.getDistributedQueryId().getRawValue());
    return proto;
}

QueryId QueryPlanSerializationUtil::deserializeQueryId(const NES::SerializableQueryId& proto)
{
    auto localId = LocalQueryId(proto.local_query_id());
    auto distributedId = DistributedQueryId(proto.distributed_query_id());
    const bool hasLocal = localId != INVALID_LOCAL_QUERY_ID;
    const bool hasDistributed = distributedId != DistributedQueryId(DistributedQueryId::INVALID);
    if (hasLocal && hasDistributed)
    {
        return QueryId::create(localId, distributedId);
    }
    if (hasLocal)
    {
        return QueryId::createLocal(localId);
    }
    if (hasDistributed)
    {
        return QueryId::createDistributed(distributedId);
    }
    return QueryId::invalid();
}
}
