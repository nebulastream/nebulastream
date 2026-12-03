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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalNestedLoopStreamTableJoin.hpp>

#include <algorithm>
#include <memory>
#include <optional>
#include <ranges>
#include <stdexcept>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/FunctionProvider.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinOperatorHandler.hpp>
#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinPhysicalOperator.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/StreamTableJoinLogicalOperator.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalOperator.hpp>
#include <UnionPhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalNestedLoopStreamTableJoin::apply(LogicalOperator logicalOperator)
{
    const auto join = logicalOperator.getAs<StreamTableJoinLogicalOperator>();
    const auto streamChild = join->getStreamChild();
    const auto tableChild = join->getTableChild();
    const auto memoryLayout = join->getTraitSet().get<MemoryLayoutTypeTrait>()->memoryLayout;
    const auto outputSchema = createPhysicalOutputSchema(join->getTraitSet());
    const auto streamSchema = createPhysicalOutputSchema(streamChild.getTraitSet());
    const auto tableSchema = createPhysicalOutputSchema(tableChild.getTraitSet());
    const auto outputOrigins = join->getTraitSet().get<OutputOriginIdsTrait>();
    PRECONDITION(std::ranges::size(*outputOrigins) == 1, "Stream-table join expects one output origin");
    const auto firstOutputOrigin = outputOrigins->begin();
    if (firstOutputOrigin == outputOrigins->end())
    {
        throw std::out_of_range("Stream-table join expects one output origin");
    }
    const auto outputOrigin = *firstOutputOrigin;

    const auto streamOriginsTrait = streamChild.getTraitSet().get<OutputOriginIdsTrait>();
    auto streamOrigins = *streamOriginsTrait | std::ranges::to<std::vector<OriginId>>();
    const auto tableOriginsTrait = tableChild.getTraitSet().get<OutputOriginIdsTrait>();
    auto tableOrigins = *tableOriginsTrait | std::ranges::to<std::vector<OriginId>>();
    PRECONDITION(!streamOrigins.empty(), "Stream-table join requires a stream origin");
    PRECONDITION(!tableOrigins.empty(), "Stream-table join requires a table origin");

    auto combinedMappings = join->getChildren()
        | std::views::transform([](const auto& child)
                                { return child.getTraitSet().template get<FieldMappingTrait>()->getUnderlying() | std::views::all; })
        | std::views::join | std::views::common | std::ranges::to<std::unordered_map>();
    const FieldMappingTrait fieldMapping{std::move(combinedMappings)};
    const auto joinFunction = join->getJoinFunction();
    auto physicalJoinFunction = QueryCompilation::FunctionProvider::lowerFunction(joinFunction, fieldMapping);

    std::unordered_set<Record::RecordFieldIdentifier> predicateFields;
    for (const auto& function : BFSRange(joinFunction))
    {
        if (const auto access = function.tryGetAs<FieldAccessLogicalFunction>())
        {
            const auto mappedField = fieldMapping.getMapping(access.value()->getField().unbound());
            if (!mappedField.has_value())
            {
                throw std::bad_optional_access{};
            }
            predicateFields.insert(mappedField.value());
        }
    }
    const auto fieldsInPredicate = [&predicateFields](const auto& schema)
    {
        return getOrderedFieldNames(schema)
            | std::views::filter([&predicateFields](const auto& field) { return predicateFields.contains(field); })
            | std::ranges::to<std::vector>();
    };

    auto streamTupleLayout = std::make_shared<DefaultPagedVectorTupleLayout>(streamSchema);
    auto tableTupleLayout = std::make_shared<DefaultPagedVectorTupleLayout>(tableSchema);
    const auto minimumPageSize = std::max(streamTupleLayout->getMinimumPageSize(), tableTupleLayout->getMinimumPageSize());
    if (conf.pageSize < minimumPageSize)
    {
        throw QueryCompilerError(
            "JOIN TABLE needs a page size of at least {} bytes, but the configured page size is {}.", minimumPageSize, conf.pageSize);
    }
    auto streamInputBufferRef = LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, streamSchema, memoryLayout);
    auto tableInputBufferRef = LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, tableSchema, memoryLayout);
    const auto handlerId = getNextOperatorHandlerId();
    auto handler = std::make_shared<NestedLoopStreamTableJoinOperatorHandler>(
        outputOrigin, std::move(streamOrigins), std::move(tableOrigins), conf.pageSize);

    const auto wrapInput = [memoryLayout](const auto& schema)
    {
        return std::make_shared<PhysicalOperatorWrapper>(
            UnionPhysicalOperator{},
            schema,
            schema,
            memoryLayout,
            memoryLayout,
            std::nullopt,
            std::nullopt,
            PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);
    };
    auto streamWrapper = wrapInput(streamSchema);
    auto tableWrapper = wrapInput(tableSchema);

    auto joinWrapper = std::make_shared<PhysicalOperatorWrapper>(
        NestedLoopStreamTableJoinPhysicalOperator{
            handlerId,
            std::move(physicalJoinFunction),
            std::move(streamInputBufferRef),
            std::move(tableInputBufferRef),
            std::move(streamTupleLayout),
            std::move(tableTupleLayout),
            fieldsInPredicate(streamSchema),
            fieldsInPredicate(tableSchema),
            outputOrigin},
        outputSchema,
        outputSchema,
        memoryLayout,
        memoryLayout,
        handlerId,
        handler,
        PhysicalOperatorWrapper::PipelineLocation::SCAN,
        std::vector{streamWrapper, tableWrapper});

    return {.root = joinWrapper, .leaves = {streamWrapper, tableWrapper}};
}

}
