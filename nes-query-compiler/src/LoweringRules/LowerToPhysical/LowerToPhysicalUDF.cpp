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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalUDF.hpp>

#include <memory>
#include <ranges>
#include <vector>

#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/UDFLogicalOperator.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <ErrorHandling.hpp>
#include <LoweringRuleRegistry.hpp>
#include <PhysicalOperator.hpp>
#include <TableUdfLoweringRegistry.hpp>
#include <UDFPhysicalOperator.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalUDF::apply(LogicalOperator logicalOperator)
{
    PRECONDITION(logicalOperator.tryGetAs<UDFLogicalOperator>(), "Expected a UDFLogicalOperator");
    const auto udfOperator = logicalOperator.getAs<UDFLogicalOperator>();
    PRECONDITION(udfOperator.get().getUdf().has_value(), "UDF '{}' must be resolved before lowering", udfOperator.get().getUdfName());
    const auto& udf = udfOperator.get().getUdf().value();

    const auto lower = TableUdfLoweringRegistry::instance().find(udf.getCompiler());
    if (!lower)
    {
        throw CannotLoadUdf("Table-valued UDF '{}': this build has no {} backend for table-valued UDFs", udf.getName(), udf.getCompiler());
    }
    auto executable = (*lower)(TableUdfLoweringRegistryArguments{.udf = udf, .importPaths = conf.getPythonUdfImportPaths()});

    /// The fields by name, as UDFLogicalOperator matched them (record.read finds them by their canonical name).
    std::vector<UDFPhysicalOperator::Field> arguments;
    for (size_t i = 0; i < udf.getArgNames().size(); ++i)
    {
        arguments.push_back({.name = QualifiedIdentifier{Identifier::parse(udf.getArgNames().at(i))}, .type = udf.getArgTypes().at(i)});
    }
    std::vector<UDFPhysicalOperator::Field> columns;
    for (const auto& column : udf.getReturnColumns())
    {
        columns.push_back({.name = QualifiedIdentifier{Identifier::parse(column.name)}, .type = column.type});
    }
    auto physicalOperator = UDFPhysicalOperator(std::move(arguments), std::move(columns), std::move(executable));

    const auto memoryLayoutTypeTrait = logicalOperator.getTraitSet().tryGet<MemoryLayoutTypeTrait>();
    PRECONDITION(memoryLayoutTypeTrait.has_value(), "Expected a memory layout type trait");
    const auto memoryLayoutType = memoryLayoutTypeTrait.value()->memoryLayout;
    const auto physicalOutputSchema = createPhysicalOutputSchema(logicalOperator.getTraitSet());
    const auto physicalInputSchema = createPhysicalOutputSchema(udfOperator.get().getChildren().at(0).getTraitSet());
    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        PhysicalOperator{physicalOperator, describe(logicalOperator)},
        physicalInputSchema,
        physicalOutputSchema,
        memoryLayoutType,
        memoryLayoutType,
        PhysicalOperatorWrapper::PipelineLocation::INTERMEDIATE);
    std::vector leaves(logicalOperator.getChildren().size(), wrapper);
    return {.root = wrapper, .leaves = {leaves}};
}

}
