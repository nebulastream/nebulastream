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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalUnion.hpp>

#include <memory>
#include <optional>
#include <ranges>
#include <utility>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <LoweringRuleRegistry.hpp>
#include <PhysicalOperator.hpp>
#include <UnionPhysicalOperator.hpp>
#include <UnionRenamePhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalUnion::apply(LogicalOperator logicalOperator)
{
    PRECONDITION(logicalOperator.tryGetAs<UnionLogicalOperator>(), "Expected a UnionLogicalOperator");

    const auto unionOp = logicalOperator.getAs<UnionLogicalOperator>();
    const auto unionChildren = unionOp.getChildren();
    INVARIANT(unionChildren.size() >= 2, "Union must have at least two children before physical lowering, got {}", unionChildren.size());

    const auto traitSet = unionOp->getTraitSet();
    const auto memoryLayoutTypeTrait = logicalOperator.getTraitSet().tryGet<MemoryLayoutTypeTrait>();
    PRECONDITION(memoryLayoutTypeTrait.has_value(), "Expected a memory layout type trait");
    const auto memoryLayoutType = memoryLayoutTypeTrait.value()->memoryLayout;

    const auto unionFieldOrdering = traitSet.get<FieldOrderingTrait>();
    const auto unionFieldMapping = traitSet.get<FieldMappingTrait>();
    const auto outputSchema = createPhysicalOutputSchema(traitSet);

    auto renames
        = unionChildren
        | std::views::transform(
              [&](const LogicalOperator& childOperator)
              {
                  const auto childTraitSet = childOperator.getTraitSet();
                  const auto childFieldMapping = childTraitSet.get<FieldMappingTrait>();
                  const auto childOutputSchema = createPhysicalOutputSchema(childTraitSet);
                  const auto childLogicalSchema = childOperator.getOutputSchema();

                  std::vector<QualifiedIdentifier> inputFields;
                  std::vector<QualifiedIdentifier> outputFields;
                  inputFields.reserve(unionFieldOrdering->getOrderedFields().size());
                  outputFields.reserve(unionFieldOrdering->getOrderedFields().size());
                  for (const auto& orderedField : unionFieldOrdering->getOrderedFields())
                  {
                      const auto childLogicalField = childLogicalSchema.getFieldByName(orderedField.getFullyQualifiedName());
                      INVARIANT(childLogicalField.has_value(), "Union child schema missing field {}", orderedField.getFullyQualifiedName());
                      const auto inputPhysicalField = childFieldMapping->getMapping(childLogicalField->unbound());
                      const auto outputPhysicalField = unionFieldMapping->getMapping(orderedField);
                      INVARIANT(
                          inputPhysicalField.has_value(),
                          "Child FieldMappingTrait missing mapping for {}",
                          orderedField.getFullyQualifiedName());
                      INVARIANT(
                          outputPhysicalField.has_value(),
                          "Union FieldMappingTrait missing mapping for {}",
                          orderedField.getFullyQualifiedName());
                      inputFields.push_back(*inputPhysicalField);
                      outputFields.push_back(*outputPhysicalField);
                  }

                  return std::make_shared<PhysicalOperatorWrapper>(
                      UnionRenamePhysicalOperator{std::move(inputFields), std::move(outputFields)},
                      childOutputSchema,
                      outputSchema,
                      memoryLayoutType,
                      memoryLayoutType,
                      PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);
              })
        | std::ranges::to<std::vector>();

    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        UnionPhysicalOperator(),
        outputSchema,
        outputSchema,
        memoryLayoutType,
        memoryLayoutType,
        std::nullopt,
        std::nullopt,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE,
        renames);

    return {.root = wrapper, .leaves = renames};
}
}
