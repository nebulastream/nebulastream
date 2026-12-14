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

#include <DataTypes/UnboundSchema.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/InputFormatterLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterProvider.hpp>
#include <PhysicalOperator.hpp>
#include <ScanPhysicalOperator.hpp>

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
    if (getSizeInBytes(outputSchema) > conf.operatorBufferSize)
    {
        throw TuplesTooLargeForPipelineBufferSize(
            "Got pipeline with an input schema size of {}, which is larger than the configured buffer size of the pipeline, which is {}",
            getSizeInBytes(outputSchema),
            conf.operatorBufferSize);
    }
    auto parsedFields = outputSchema | std::views::transform([](const auto& field) { return field.getFullyQualifiedName(); })
        | std::ranges::to<std::vector>();

    const auto scanWrapper = std::make_shared<PhysicalOperatorWrapper>(
        ScanPhysicalOperator(provideInputFormatter(formatter->getDescriptor(), sourceLayout), std::move(parsedFields)),
        createPhysicalOutputSchema(formatter->getChild().getTraitSet()),
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        std::nullopt,
        std::nullopt,
        PhysicalOperatorWrapper::PipelineLocation::SCAN);
    return {.root = scanWrapper, .leaves = {scanWrapper}};
}

}
