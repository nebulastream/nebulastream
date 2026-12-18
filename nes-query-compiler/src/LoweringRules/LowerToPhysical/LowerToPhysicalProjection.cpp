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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalProjection.hpp>

#include <cstddef>
#include <memory>
#include <optional>
#include <ranges>
#include <utility>
#include <vector>


#include <DataTypes/UnboundField.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/FunctionProvider.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/SchemaFactory.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterProvider.hpp>
#include <LoweringRuleRegistry.hpp>
#include <MapPhysicalOperator.hpp>
#include <PhysicalOperator.hpp>
#include <ScanPhysicalOperator.hpp>

namespace
{
NES::ScanPhysicalOperator createScanOperator(
    const NES::TypedLogicalOperator<NES::ProjectionLogicalOperator>& projectionOp,
    const size_t bufferSize,
    const NES::Schema<NES::QualifiedUnboundField, NES::Ordered>& inputSchema,
    NES::MemoryLayoutType memoryLayoutType)
{
    const auto sourceDescriptorOpt = [&]
    {
        if (const auto sourceOp = projectionOp->getChild().tryGetAs<NES::SourceDescriptorLogicalOperator>())
        {
            return std::optional{sourceOp.value()->getSourceDescriptor()};
        }
        return std::optional<NES::SourceDescriptor>{};
    }();

    auto inputFieldNames = projectionOp->getAccessedFields()
        | std::views::transform([](const auto& field) -> NES::QualifiedIdentifier { return field.getFullyQualifiedName(); })
        | std::ranges::to<std::vector>();

    const auto memoryProvider = NES::LowerSchemaProvider::lowerSchema(bufferSize, inputSchema, memoryLayoutType);
    if (sourceDescriptorOpt.has_value())
    {
        if (sourceDescriptorOpt.value().getInputFormatType() != NES::Identifier::parse("NATIVE"))
        {
            return NES::ScanPhysicalOperator(
                provideInputFormatter(sourceDescriptorOpt.value().getInputFormatterDescriptor(), memoryProvider),
                std::move(inputFieldNames));
        }
    }
    return NES::ScanPhysicalOperator(memoryProvider, std::move(inputFieldNames));
}

}

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalProjection::apply(LogicalOperator projectionLogicalOperator)
{
    auto projection = projectionLogicalOperator.getAs<ProjectionLogicalOperator>();
    const auto traitSet = projectionLogicalOperator.getTraitSet();
    const auto childTraitSet = projection->getChild().getTraitSet();

    const auto outputSchema = createPhysicalOutputSchema(traitSet);
    const auto inputSchema = createPhysicalOutputSchema(childTraitSet);

    const auto memoryLayoutTypeTrait = traitSet.get<MemoryLayoutTypeTrait>();
    const auto memoryLayoutType = memoryLayoutTypeTrait->memoryLayout;

    auto bufferSize = conf.operatorBufferSize;

    std::shared_ptr<PhysicalOperatorWrapper> child;
    std::shared_ptr<PhysicalOperatorWrapper> leaf;
    /// Create a scan if this projection was placed directly after the source.
    /// Any other projection does not receive a scan here, otherwise we might create an unnecessary pipeline.
    /// Scans needed for UNION are inserted in the Pipelining-Phase already.
    if (projection->getChild().tryGetAs<SourceDescriptorLogicalOperator>())
    {
        auto scan = createScanOperator(projection, bufferSize, inputSchema, memoryLayoutType);
        auto scanWrapper = std::make_shared<PhysicalOperatorWrapper>(
            scan,
            inputSchema,
            outputSchema,
            memoryLayoutType,
            memoryLayoutType,
            std::nullopt,
            std::nullopt,
            PhysicalOperatorWrapper::PipelineLocation::SCAN);

        child = scanWrapper;
        leaf = scanWrapper;
    }

    auto fieldMappingTrait = traitSet.get<FieldMappingTrait>();
    const auto childFieldMapping = childTraitSet.get<FieldMappingTrait>();
    for (const auto& [fieldName, function] : projection->getProjections())
    {
        auto targetName = fieldMappingTrait->getMapping(unbind(fieldName));
        PRECONDITION(targetName.has_value(), "Projection name was not in field mapping");
        auto physicalFunction = QueryCompilation::FunctionProvider::lowerFunction(function, *childFieldMapping);
        auto physicalOperator = MapPhysicalOperator(std::move(targetName).value(), physicalFunction);

        child = std::make_shared<PhysicalOperatorWrapper>(
            physicalOperator,
            inputSchema,
            outputSchema,
            memoryLayoutType,
            memoryLayoutType,
            std::nullopt,
            std::nullopt,
            PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE,
            child == nullptr ? std::vector<std::shared_ptr<PhysicalOperatorWrapper>>{} : std::vector{child});

        if (leaf == nullptr)
        {
            leaf = child;
        }
    }
    if (projection->hasAsterisk())
    {
        for (const auto& childField : childTraitSet.get<FieldOrderingTrait>()->getOrderedFields())
        {
            const auto childPhysicalName = childFieldMapping->getMapping(childField);
            const auto targetName = fieldMappingTrait->getMapping(childField);
            PRECONDITION(childPhysicalName.has_value() && targetName.has_value(), "Asterisk field was not in field mapping");
            if (*childPhysicalName != *targetName)
            {
                auto physicalOperator = MapPhysicalOperator(*targetName, FieldAccessPhysicalFunction{*childPhysicalName});
                child = std::make_shared<PhysicalOperatorWrapper>(
                    physicalOperator,
                    inputSchema,
                    outputSchema,
                    memoryLayoutType,
                    memoryLayoutType,
                    std::nullopt,
                    std::nullopt,
                    PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE,
                    child == nullptr ? std::vector<std::shared_ptr<PhysicalOperatorWrapper>>{} : std::vector{child});
                if (leaf == nullptr)
                {
                    leaf = child;
                }
            }
        }
    }
    return {.root = child, .leaves = {leaf}};
}
}
