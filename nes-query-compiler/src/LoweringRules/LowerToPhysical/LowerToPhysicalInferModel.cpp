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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalInferModel.hpp>

#include <memory>
#include <utility>
#include <vector>

#include <ranges>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Schema/Schema.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <InferModelPhysicalOperator.hpp>
#include <Inference.hpp>
#include <LoweringRuleRegistry.hpp>
#include <Model.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalInferModel::apply(LogicalOperator logicalOperator)
{
    PRECONDITION(logicalOperator.tryGetAs<InferModelLogicalOperator>(), "Expected an InferModelLogicalOperator");
    const auto inferModelOp = logicalOperator.getAs<InferModelLogicalOperator>();

    /// Move the imported model to its executable form. Deliberately deferred to
    /// lowering so the coordinator only ships the imported IR across the wire. The
    /// schema and signature travel with the `ImportedModel` and are propagated by
    /// `compileModel`, so no extra wiring is needed here.
    auto compiled = compileModel(inferModelOp.get().getModel().getImported());
    if (!compiled)
    {
        throw CannotLoadModel("Failed to compile model during lowering: {}", compiled.error().message);
    }
    auto model = std::move(*compiled);

    /// The model's declared schema gives the order and the logical names of the inputs and outputs.
    /// `withInferredSchema` already verified that the child has a field for each model input.
    const auto getPhysicalNames = [](const auto& modelFields, const LogicalOperator& producer)
    {
        const auto fieldMapping = producer.getTraitSet().get<FieldMappingTrait>();
        const auto producedFields = producer.getOutputSchema();
        return modelFields
            | std::views::transform(
                   [&](const UnqualifiedUnboundField& modelField)
                   {
                       /// The mapping is keyed by name and data type, so the lookup needs the field of the producer.
                       const auto field = producedFields[modelField.getFullyQualifiedName()];
                       INVARIANT(field.has_value(), "Model field {} not found in schema", modelField);
                       return getPhysicalName(*fieldMapping, field->unbound());
                   })
            | std::ranges::to<std::vector>();
    };
    /// VARSIZED is the bulk-byte escape hatch: the validation when a model is created enforces
    /// that a VARSIZED side has exactly one field, so checking the first field is sufficient.
    const auto& modelInputs = inferModelOp.get().getModel().getSchema().inputs;
    const auto& modelOutputs = inferModelOp.get().getModel().getSchema().outputs;
    const bool varsizedInput = modelInputs.size() > 0 && modelInputs.begin()->getDataType().isType(DataType::Type::VARSIZED);
    const bool varsizedOutput = modelOutputs.size() > 0 && modelOutputs.begin()->getDataType().isType(DataType::Type::VARSIZED);
    auto physicalOperator = InferModelPhysicalOperator(
        std::move(model),
        getPhysicalNames(modelInputs, inferModelOp.getChildren().at(0)),
        getPhysicalNames(modelOutputs, logicalOperator),
        varsizedInput,
        varsizedOutput);

    NES_DEBUG("Lowering InferModel operator for model '{}' to InferModelPhysicalOperator", inferModelOp.get().getModel().getName())

    const auto memoryLayoutTypeTrait = logicalOperator.getTraitSet().tryGet<MemoryLayoutTypeTrait>();
    PRECONDITION(memoryLayoutTypeTrait.has_value(), "Expected a memory layout type trait");
    const auto memoryLayoutType = memoryLayoutTypeTrait.value()->memoryLayout;

    const auto physicalOutputSchema = createPhysicalOutputSchema(logicalOperator.getTraitSet());
    const auto physicalInputSchema = createPhysicalOutputSchema(inferModelOp.get().getChildren().at(0).getTraitSet());

    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        physicalOperator,
        physicalInputSchema,
        physicalOutputSchema,
        memoryLayoutType,
        memoryLayoutType,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);

    std::vector leaves(logicalOperator.getChildren().size(), wrapper);
    return {.root = wrapper, .leaves = {leaves}};
}

}
