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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalInputFormatter.hpp>

#include <memory>
#include <optional>
#include <ranges>
#include <vector>

#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/InputFormatterLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <InputFormatterPhysicalOperator.hpp>
#include <InputFormatterProvider.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalInputFormatter::apply(LogicalOperator logicalOperator)
{
    const auto formatter = logicalOperator.getAs<InputFormatterLogicalOperator>();
    const auto traitSet = logicalOperator.getTraitSet();
    const auto memoryLayoutType = traitSet.get<MemoryLayoutTypeTrait>()->memoryLayout;
    const auto source = formatter->getChild().tryGetAs<SourceDescriptorLogicalOperator>();
    INVARIANT(source.has_value(), "An input formatter must follow its source");

    /// The raw data hold the fields in the order that the source declares, which field ordering may change above.
    const auto sourceLayout
        = LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, source.value()->getSourceDescriptor().getSchema(), memoryLayoutType);
    const auto outputSchema = createPhysicalOutputSchema(traitSet);

    auto parsedFields = outputSchema | std::views::transform([](const auto& field) { return field.getFullyQualifiedName(); })
        | std::ranges::to<std::vector<Record::RecordFieldIdentifier>>();
    const auto& descriptor = formatter->getDescriptor();
    const auto scanWrapper = std::make_shared<PhysicalOperatorWrapper>(
        InputFormatterPhysicalOperator(provideInputFormatter(descriptor, sourceLayout, std::move(parsedFields))),
        createPhysicalOutputSchema(formatter->getChild().getTraitSet()),
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        std::nullopt,
        std::nullopt,
        PhysicalOperatorWrapper::PipelineLocation::SCAN);

    const auto emitHandlerId = getNextOperatorHandlerId();
    const auto emitWrapper = std::make_shared<PhysicalOperatorWrapper>(
        EmitPhysicalOperator(emitHandlerId, LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, outputSchema, memoryLayoutType)),
        outputSchema,
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        emitHandlerId,
        std::make_shared<EmitOperatorHandler>(),
        PhysicalOperatorWrapper::PipelineLocation::EMIT,
        std::vector{scanWrapper});
    return {.root = emitWrapper, .leaves = {scanWrapper}};
}

}
