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

#include <Operators/UDFLogicalOperator.hpp>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

UDFLogicalOperator::UDFLogicalOperator(WeakLogicalOperator self, std::string udfName)
    : ManagedByOperator(std::move(self)), udfName(std::move(udfName))
{
}

UDFLogicalOperator::UDFLogicalOperator(WeakLogicalOperator self, UdfDescriptor udf)
    : ManagedByOperator(std::move(self)), udfName(udf.getName()), udf(std::move(udf))
{
}

UDFLogicalOperator::UDFLogicalOperator(WeakLogicalOperator self, UdfDescriptor udf, LogicalOperator child)
    : ManagedByOperator(std::move(self)), udfName(udf.getName()), udf(std::move(udf)), child(std::move(child))
{
    inferLocalSchema();
}

const std::string& UDFLogicalOperator::getUdfName() const
{
    return udfName;
}

const std::optional<UdfDescriptor>& UDFLogicalOperator::getUdf() const
{
    return udf;
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
std::string_view UDFLogicalOperator::getName() const noexcept
{
    return NAME;
}

bool UDFLogicalOperator::operator==(const UDFLogicalOperator& rhs) const
{
    return udfName == rhs.udfName && udf == rhs.udf && outputSchema == rhs.outputSchema && traitSet == rhs.traitSet;
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
std::string UDFLogicalOperator::explain(const ExplainVerbosity verbosity, const OperatorId opId) const
{
    std::vector<std::string> arguments;
    std::vector<std::string> columns;
    if (udf.has_value())
    {
        arguments = udf->getArgNames();
        columns = udf->getReturnColumns()
            | std::views::transform([](const UdfReturnColumn& column) { return fmt::format("{}:{}", column.name, column.type); })
            | std::ranges::to<std::vector>();
    }
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format(
            "UDF(opId: {}, udf: {}, arguments: [{}], columns: [{}], traitSet: {})",
            opId,
            udfName,
            fmt::join(arguments, ", "),
            fmt::join(columns, ", "),
            traitSet.explain(verbosity));
    }
    return fmt::format("UDF(udf: {}, arguments: [{}], columns: [{}])", udfName, fmt::join(arguments, ", "), fmt::join(columns, ", "));
}

std::vector<UnqualifiedUnboundField> UDFLogicalOperator::columnFields() const
{
    PRECONDITION(udf.has_value(), "UDF '{}' must be resolved before schema inference", udfName);
    return udf->getReturnColumns()
        | std::views::transform([](const UdfReturnColumn& column)
                                { return UnqualifiedUnboundField{Identifier::parse(column.name), column.type}; })
        | std::ranges::to<std::vector>();
}

void UDFLogicalOperator::inferLocalSchema()
{
    PRECONDITION(child.has_value(), "UDF requires a child for local schema inference");
    PRECONDITION(udf.has_value(), "UDF '{}' must be resolved before schema inference", udfName);
    const auto childOutput = child->getOutputSchema();

    /// Each argument is the child's field of the same name. A NOT NULL argument needs a field that is not nullable: for a
    /// NULL, the UDF could neither run nor return one value instead.
    const auto& argNames = udf->getArgNames();
    const auto& argTypes = udf->getArgTypes();
    for (size_t i = 0; i < argNames.size(); ++i)
    {
        const auto field = childOutput[Identifier::parse(argNames.at(i))];
        if (!field.has_value())
        {
            throw CannotInferSchema("UDF '{}': argument '{}' is not a field of its input", udfName, argNames.at(i));
        }
        if (field->getDataType().type != argTypes.at(i).type)
        {
            throw CannotInferSchema(
                "UDF '{}': argument '{}' is {}, but the field of its input is {}",
                udfName,
                argNames.at(i),
                argTypes.at(i),
                field->getDataType());
        }
        if (field->getDataType().nullable && !argTypes.at(i).nullable)
        {
            throw CannotInferSchema(
                "UDF '{}': argument '{}' is NOT NULL, but the field of its input is nullable (use ASSERT_NOT_NULL)", udfName, argNames.at(i));
        }
    }

    auto outputFields = childOutput | RangeUnbinder{} | std::ranges::to<std::vector>();
    std::ranges::copy(columnFields(), std::back_inserter(outputFields));
    auto outputSchemaOrCollisions = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(outputFields);
    if (!outputSchemaOrCollisions.has_value())
    {
        throw CannotInferSchema(
            "UDF '{}': its columns collide with fields of its input: {}",
            udfName,
            Schema<UnqualifiedUnboundField, Unordered>::createCollisionString(outputSchemaOrCollisions.error()));
    }
    outputSchema = std::move(outputSchemaOrCollisions).value();
}

UDFLogicalOperator UDFLogicalOperator::withInferredSchema() const
{
    PRECONDITION(child.has_value(), "UDF requires a child");
    auto copy = *this;
    copy.child = copy.child->withInferredSchema();
    copy.inferLocalSchema();
    return copy;
}

TraitSet UDFLogicalOperator::getTraitSet() const
{
    return traitSet;
}

UDFLogicalOperator UDFLogicalOperator::withTraitSet(TraitSet newTraitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(newTraitSet);
    return copy;
}

UDFLogicalOperator UDFLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> newChildren) const
{
    PRECONDITION(newChildren.size() == 1, "Can only set exactly one child for UDF, got {}", newChildren.size());
    auto copy = *this;
    copy.child = std::move(newChildren.front());
    return copy;
}

UDFLogicalOperator UDFLogicalOperator::withChildren(std::vector<LogicalOperator> newChildren) const
{
    PRECONDITION(newChildren.size() == 1, "Can only set exactly one child for UDF, got {}", newChildren.size());
    auto copy = *this;
    copy.child = std::move(newChildren.front());
    copy.inferLocalSchema();
    return copy;
}

Schema<Field, Unordered> UDFLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "Accessed output schema before calling schema inference");
    return NES::bindToOperator(self.lock(), outputSchema.value());
}

Schema<Field, Ordered> UDFLogicalOperator::getOrderedOutputSchema(const ChildOutputOrderProvider orderProvider) const
{
    PRECONDITION(child.has_value(), "UDF requires a child to derive its ordered output schema");
    /// The child's fields in their order, then the UDF's columns in their declared order.
    std::vector<UnqualifiedUnboundField> fields = orderProvider(child.value()) | RangeUnbinder{} | std::ranges::to<std::vector>();
    std::ranges::copy(columnFields(), std::back_inserter(fields));
    auto orderedOrCollisions = Schema<UnqualifiedUnboundField, Ordered>::tryCreateCollisionFree(std::move(fields));
    if (!orderedOrCollisions.has_value())
    {
        throw CannotInferSchema(
            "UDF '{}': its columns collide with fields of its input: {}",
            udfName,
            Schema<UnqualifiedUnboundField, Ordered>::createCollisionString(orderedOrCollisions.error()));
    }
    return NES::bindToOperator(self.lock(), std::move(orderedOrCollisions).value());
}

std::vector<LogicalOperator> UDFLogicalOperator::getChildren() const
{
    if (child.has_value())
    {
        return {*child};
    }
    return {};
}

LogicalOperator UDFLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Child not set when trying to retrieve child");
    return child.value();
}

Reflected Reflector<TypedLogicalOperator<UDFLogicalOperator>>::operator()(
    const TypedLogicalOperator<UDFLogicalOperator>& op, const ReflectionContext& context) const
{
    PRECONDITION(op->getUdf().has_value(), "UDF '{}' must be resolved before it is serialized", op->getUdfName());
    return context.reflect(detail::ReflectedUDFLogicalOperator{.operatorId = op.getId(), .udf = context.reflect(op->getUdf().value())});
}

Unreflector<TypedLogicalOperator<UDFLogicalOperator>>::Unreflector(ContextType plan) : plan(std::move(plan))
{
}

TypedLogicalOperator<UDFLogicalOperator>
Unreflector<TypedLogicalOperator<UDFLogicalOperator>>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [operatorId, udf] = context.unreflect<detail::ReflectedUDFLogicalOperator>(rfl);
    auto children = plan->getChildrenFor(operatorId, context);
    if (children.size() != 1)
    {
        throw CannotDeserialize("UDFLogicalOperator requires exactly one child, but got {}", children.size());
    }
    return TypedLogicalOperator<UDFLogicalOperator>{context.unreflect<UdfDescriptor>(udf), std::move(children.at(0))};
}

}

std::size_t std::hash<NES::UDFLogicalOperator>::operator()(const NES::UDFLogicalOperator& op) const noexcept
{
    return std::hash<std::string>{}(op.getUdfName());
}
