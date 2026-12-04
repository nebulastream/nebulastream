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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalSink.hpp>

#include <memory>
#include <optional>
#include <ranges>
#include <utility>
#include <vector>

#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/RowFieldsTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <Util/Variant.hpp>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <ErrorHandling.hpp>
#include <LoweringRuleRegistry.hpp>
#include <PhysicalOperator.hpp>
#include <SinkPhysicalOperator.hpp>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <MapPhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalSink::apply(LogicalOperator logicalOperator)
{
    auto sink = logicalOperator.getAs<SinkLogicalOperator>();
    auto sinkDescriptorOpt = sink->getSinkDescriptor();
    PRECONDITION(sinkDescriptorOpt.has_value(), "Expected SinkLogicalOperator to have sink descriptor");

    const auto traitSet = sink->getTraitSet();

    const auto memoryLayoutTypeTrait = traitSet.get<MemoryLayoutTypeTrait>();
    const auto memoryLayoutType = memoryLayoutTypeTrait->memoryLayout;

    auto childTraitSet = sink->getChild()->getTraitSet();
    const auto inputFieldMapping = childTraitSet.get<FieldMappingTrait>();
    const auto childFieldOrdering = childTraitSet.get<FieldOrderingTrait>();

    const auto inputSchemaWithRedirections
        = createSchemaFromTraits(inputFieldMapping->getUnderlying(), childFieldOrdering->getOrderedFields());
    const auto inputSchema = Schema<QualifiedUnboundField, Ordered>{childFieldOrdering->getOrderedFields()};
    const auto outputSchema = *NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptorOpt->getSchema());

    /// If in the input to the sink a field has been renamed by the field mapping,
    /// we need to add a projection that renames it back so that it is aligned with the sinks output format
    /// We might be able to get rid of this if there would be a mapping in the output formatter
    std::vector<std::pair<Identifier, FieldAccessPhysicalFunction>> fieldAccesses;
    bool requiresProjection = false;
    for (const auto& childOutputField : sink->getChild()->getOutputSchema())
    {
        const auto foundMapping = inputFieldMapping->getMapping(childOutputField.unbound());
        INVARIANT(foundMapping.has_value(), "Field mapping trait was not set for child of sink");
        if (childOutputField.getFullyQualifiedName() != *foundMapping)
        {
            requiresProjection = true;
            fieldAccesses.emplace_back(childOutputField.getLastName(), FieldAccessPhysicalFunction{*foundMapping});
        }
    }


    const auto childWithLeaf = [&]
    {
        if (requiresProjection)
        {
            auto firstChild = [&]
            {
                auto physicalFunction = std::ranges::begin(fieldAccesses)->second;
                auto physicalOperator = MapPhysicalOperator(std::ranges::begin(fieldAccesses)->first, physicalFunction);
                return std::make_shared<PhysicalOperatorWrapper>(
                    PhysicalOperator{physicalOperator, describe(logicalOperator)},
                    inputSchemaWithRedirections,
                    inputSchema,
                    memoryLayoutType,
                    memoryLayoutType,
                    PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);
            }();

            auto currentChild = firstChild;
            for (const auto& [fieldName, function] : fieldAccesses | std::views::drop(1))
            {
                auto physicalOperator = MapPhysicalOperator(fieldName, function);
                currentChild = std::make_shared<PhysicalOperatorWrapper>(
                    PhysicalOperator{physicalOperator, describe(logicalOperator)},
                    inputSchemaWithRedirections,
                    inputSchema,
                    memoryLayoutType,
                    memoryLayoutType,
                    std::nullopt,
                    std::nullopt,
                    PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE,
                    std::vector{currentChild});
            }
            return std::optional{std::pair{currentChild, firstChild}};
        }
        return std::optional<std::pair<std::shared_ptr<PhysicalOperatorWrapper>, std::shared_ptr<PhysicalOperatorWrapper>>>();
    }();


    auto physicalOperator = SinkPhysicalOperator(sinkDescriptorOpt.value()); /// NOLINT(bugprone-unchecked-optional-access)
    auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        PhysicalOperator{physicalOperator, describe(logicalOperator)},
        inputSchema,
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);

    /// The process exchanges Arrow buffers that also hold the columns of the UDF results, so the buffers of the input are converted here.
    /// The results are not in the records, thus the emit leaves their columns for the process to fill in.
    static const auto PythonProcessType = Identifier::parse("PythonProcess");
    auto parent = wrapper;
    if (Identifier::parse(sinkDescriptorOpt->getSinkType()) == PythonProcessType)
    {
        const auto batchSchema = Schema<QualifiedUnboundField, Ordered>{traitSet.get<FieldOrderingTrait>()->getOrderedFields()};
        const auto handlerId = getNextOperatorHandlerId();
        auto emit = std::make_shared<PhysicalOperatorWrapper>(
            PhysicalOperator{EmitPhysicalOperator(
                handlerId,
                LowerSchemaProvider::lowerSchemaToArrow(
                    conf.operatorBufferSize,
                    batchSchema,
                    hasTrait<RowFieldsTrait>(traitSet) ? traitSet.get<RowFieldsTrait>()->positions : std::vector<uint64_t>{})), OperatorDescription{"ARROW"}},
            inputSchemaWithRedirections,
            batchSchema,
            memoryLayoutType,
            MemoryLayoutType::ARROW_LAYOUT,
            handlerId,
            std::make_shared<EmitOperatorHandler>(),
            PhysicalOperatorWrapper::PipelineLocation::EMIT);
        wrapper->setChildren({emit});
        parent = emit;
    }
    /// The inference source writes the model's outputs into the buffers, so they also hold the slots of the outputs, in the row
    /// layout. The outputs are not in the records, thus the emit leaves their slots for the source to fill in.
    static const auto InferenceType = Identifier::parse("Inference");
    if (Identifier::parse(sinkDescriptorOpt->getSinkType()) == InferenceType)
    {
        const auto batchSchema = Schema<QualifiedUnboundField, Ordered>{traitSet.get<FieldOrderingTrait>()->getOrderedFields()};
        const auto handlerId = getNextOperatorHandlerId();
        auto emit = std::make_shared<PhysicalOperatorWrapper>(
            PhysicalOperator{EmitPhysicalOperator(handlerId, LowerSchemaProvider::lowerSchema(conf.operatorBufferSize, batchSchema, MemoryLayoutType::ROW_LAYOUT)), OperatorDescription{"NATIVE"}},
            inputSchemaWithRedirections,
            batchSchema,
            memoryLayoutType,
            MemoryLayoutType::ROW_LAYOUT,
            handlerId,
            std::make_shared<EmitOperatorHandler>(),
            PhysicalOperatorWrapper::PipelineLocation::EMIT);
        wrapper->setChildren({emit});
        parent = emit;
    }

    auto leaves = [&]
    {
        if (childWithLeaf.has_value())
        {
            parent->setChildren({childWithLeaf.value().first});
            return std::vector{childWithLeaf.value().second};
        }
        return std::vector{parent};
    }();

    /// Creates a physical leaf for each logical leaf. Required, as this operator can have any number of sources.
    return {.root = wrapper, .leaves = {leaves}};
}
}
