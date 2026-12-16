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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalDelta.hpp>

#include <cstddef>
#include <memory>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Functions/FunctionProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/DeltaLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <DeltaOperatorHandler.hpp>
#include <DeltaPhysicalOperator.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalDelta::apply(LogicalOperator logicalOperator)
{
    PRECONDITION(logicalOperator.tryGetAs<DeltaLogicalOperator>(), "Expected a DeltaLogicalOperator");
    const auto delta = logicalOperator.getAs<DeltaLogicalOperator>();

    const auto inputTraits = delta->getChild().getTraitSet();
    const auto outputTraits = logicalOperator.getTraitSet();
    const auto inputMapping = inputTraits.get<FieldMappingTrait>();
    const auto outputMapping = outputTraits.get<FieldMappingTrait>();
    const auto outputSchema = delta->getOutputSchema();

    /// Build physical delta expressions and the delta field layout for serialization.
    std::vector<PhysicalDeltaExpression> physicalExpressions;
    std::vector<DeltaFieldLayoutEntry> deltaFieldLayout;
    size_t deltaFieldsEntrySize = 0;
    for (const auto& [alias, function] : delta->getDeltaExpressions())
    {
        auto physicalFunction = QueryCompilation::FunctionProvider::lowerFunction(function, *inputMapping);
        const auto output = outputSchema.getFieldByName(alias).value();
        const auto targetField = outputMapping->getMapping(output.unbound()).value();
        const auto dataType = output.getDataType();
        physicalExpressions.push_back({std::move(physicalFunction), targetField, dataType});
        deltaFieldLayout.push_back({targetField, dataType});
        deltaFieldsEntrySize += dataType.getSizeInBytesWithoutNull();
    }

    /// Build full record layout from the input schema for serializing pending first records.
    const auto inputSchema = createPhysicalOutputSchema(inputTraits);
    std::vector<DeltaFieldLayoutEntry> fullRecordLayout;
    size_t fullRecordEntrySize = 0;
    for (const auto& field : inputSchema)
    {
        fullRecordLayout.push_back({field.getFullyQualifiedName(), field.getDataType()});
        fullRecordEntrySize += field.getDataType().getSizeInBytesWithoutNull();
    }

    const auto handlerId = getNextOperatorHandlerId();
    const auto handler = std::make_shared<DeltaOperatorHandler>(deltaFieldsEntrySize, fullRecordEntrySize);

    const DeltaPhysicalOperator physicalOperator{
        std::move(physicalExpressions),
        handlerId,
        std::move(deltaFieldLayout),
        deltaFieldsEntrySize,
        std::move(fullRecordLayout),
        fullRecordEntrySize};

    const auto memoryLayoutTypeTrait = logicalOperator.getTraitSet().tryGet<MemoryLayoutTypeTrait>();
    PRECONDITION(memoryLayoutTypeTrait.has_value(), "Expected a memory layout type trait");
    const auto memoryLayoutType = memoryLayoutTypeTrait.value()->memoryLayout;
    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        physicalOperator,
        inputSchema,
        createPhysicalOutputSchema(outputTraits),
        memoryLayoutType,
        memoryLayoutType,
        handlerId,
        handler,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);

    return {.root = wrapper, .leaves = {wrapper}};
}
}
