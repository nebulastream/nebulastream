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

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/DecoderLogicalOperator.hpp>
#include <Operators/Sources/InputFormatterLogicalOperator.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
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
    const auto source = findUnformattedSource(formatter->getChild());
    INVARIANT(source.has_value(), "An input formatter must follow its source or the source's last decoder");

    /// The formatter takes the n-th field of a tuple in the bytes as the n-th field of the source's schema.
    /// Field ordering may give the operators below a different order, so the formatter's layout uses the schema as the source declares it.
    const auto sourceLayout
        = LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, source.value()->getSourceDescriptor().getSchema(), memoryLayoutType);
    const auto outputSchema = createPhysicalOutputSchema(traitSet);
    auto parsedFields = outputSchema | std::views::transform([](const auto& field) { return field.getFullyQualifiedName(); })
        | std::ranges::to<std::vector<QualifiedIdentifier>>();

    const auto& descriptor = formatter->getDescriptor();
    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        ScanPhysicalOperator(provideInputFormatter(descriptor, sourceLayout), std::move(parsedFields)),
        createPhysicalOutputSchema(formatter->getChild().getTraitSet()),
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        std::nullopt,
        std::nullopt,
        descriptor.getExecution() == InputFormatterExecution::SEQUENTIAL ? PhysicalOperatorWrapper::PipelineLocation::SOURCE_THREAD_SCAN
                                                                         : PhysicalOperatorWrapper::PipelineLocation::SCAN);
    return {.root = wrapper, .leaves = {wrapper}};
}

}
