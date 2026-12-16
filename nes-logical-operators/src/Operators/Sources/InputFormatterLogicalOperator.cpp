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

#include <Operators/Sources/InputFormatterLogicalOperator.hpp>

#include <algorithm>
#include <cstdint>
#include <functional>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{

InputFormatterLogicalOperator::InputFormatterLogicalOperator(
    WeakLogicalOperator self,
    InputFormatterDescriptor descriptor,
    std::optional<std::vector<Identifier>> projectedFields,
    LogicalOperator child)
    : ManagedByOperator(std::move(self))
    , descriptor(std::move(descriptor))
    , projectedFields(std::move(projectedFields))
    , child(std::move(child))
{
    inferLocalSchema();
}

TypedLogicalOperator<InputFormatterLogicalOperator> InputFormatterLogicalOperator::create(
    InputFormatterDescriptor descriptor, LogicalOperator child, std::optional<std::vector<Identifier>> projectedFields)
{
    PRECONDITION(not descriptor.isNative(), "A source in the NATIVE format needs no input formatter");
    return TypedLogicalOperator<InputFormatterLogicalOperator>{std::move(descriptor), std::move(projectedFields), std::move(child)};
}

const InputFormatterDescriptor& InputFormatterLogicalOperator::getDescriptor() const
{
    return descriptor;
}

const std::optional<std::vector<Identifier>>& InputFormatterLogicalOperator::getProjectedFields() const
{
    return projectedFields;
}

InputFormatterLogicalOperator InputFormatterLogicalOperator::withProjectedFields(std::vector<Identifier> projectedFields) const
{
    std::ranges::sort(projectedFields, {}, [](const Identifier& field) { return field.asCanonicalString(); });
    auto copy = *this;
    copy.projectedFields = std::move(projectedFields);
    copy.inferLocalSchema();
    return copy;
}

std::string_view InputFormatterLogicalOperator::getName() const noexcept
{
    return NAME;
}

std::string InputFormatterLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId id) const
{
    const auto fields
        = projectedFields.transform([](const auto& fields) { return fmt::format(", fields: [{}]", fmt::join(fields, ", ")); }).value_or("");
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format(
            "INPUT_FORMATTER(opId: {}, type: {}{}, traitSet: {})",
            id,
            descriptor.getInputFormatterType(),
            fields,
            traitSet.explain(verbosity));
    }
    return fmt::format("INPUT_FORMATTER({}{})", descriptor.getInputFormatterType(), fields);
}

bool InputFormatterLogicalOperator::operator==(const InputFormatterLogicalOperator& rhs) const
{
    return descriptor == rhs.descriptor && projectedFields == rhs.projectedFields && outputSchema == rhs.outputSchema
        && traitSet == rhs.traitSet;
}

void InputFormatterLogicalOperator::inferLocalSchema()
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    const auto sourceSchema = unbind(child->getOutputSchema());
    if (not projectedFields.has_value())
    {
        outputSchema = sourceSchema;
        return;
    }
    outputSchema = sourceSchema
        | std::views::filter(
                       [this](const UnqualifiedUnboundField& field)
                       {
                           const Identifier& name = field.getFullyQualifiedName();
                           return std::ranges::contains(*projectedFields, name);
                       })
        | std::ranges::to<Schema<UnqualifiedUnboundField, Unordered>>();
    INVARIANT(
        std::ranges::distance(*outputSchema) == std::ranges::ssize(*projectedFields),
        "Some of the projected fields {} are not fields of the source",
        fmt::join(*projectedFields, ", "));
}

InputFormatterLogicalOperator InputFormatterLogicalOperator::withInferredSchema() const
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    auto copy = *this;
    copy.child = copy.child->withInferredSchema();
    copy.inferLocalSchema();
    return copy;
}

TraitSet InputFormatterLogicalOperator::getTraitSet() const
{
    return traitSet;
}

InputFormatterLogicalOperator InputFormatterLogicalOperator::withTraitSet(TraitSet traitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(traitSet);
    return copy;
}

InputFormatterLogicalOperator InputFormatterLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "An input formatter has exactly one child, got {}", children.size());
    auto copy = *this;
    copy.child = std::move(children.at(0));
    return copy;
}

InputFormatterLogicalOperator InputFormatterLogicalOperator::withChildren(std::vector<LogicalOperator> children) const
{
    auto copy = withChildrenUnsafe(std::move(children));
    copy.inferLocalSchema();
    return copy;
}

std::vector<LogicalOperator> InputFormatterLogicalOperator::getChildren() const
{
    if (child.has_value())
    {
        return {*child};
    }
    return {};
}

LogicalOperator InputFormatterLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Child not set when trying to retrieve child");
    return *child;
}

Schema<Field, Unordered> InputFormatterLogicalOperator::getOutputSchema() const
{
    INVARIANT(outputSchema.has_value(), "Accessed output schema before calling schema inference");
    return NES::bindToOperator(self.lock(), outputSchema.value());
}

/// Decoders between the source and its formatter must be looked through here, in LowerToPhysicalInputFormatter and in the
/// formatter case of ProjectionPushdownRule.
std::optional<TypedLogicalOperator<SourceDescriptorLogicalOperator>> findOwningSource(const LogicalOperator& op)
{
    if (const auto formatter = op.tryGetAs<InputFormatterLogicalOperator>())
    {
        return formatter.value()->getChild().tryGetAs<SourceDescriptorLogicalOperator>();
    }
    return op.tryGetAs<SourceDescriptorLogicalOperator>();
}

Reflected Reflector<TypedLogicalOperator<InputFormatterLogicalOperator>>::operator()(
    const TypedLogicalOperator<InputFormatterLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedInputFormatterLogicalOperator{
            .operatorId = op.getId(), .descriptor = op->getDescriptor(), .projectedFields = op->getProjectedFields()});
}

Unreflector<TypedLogicalOperator<InputFormatterLogicalOperator>>::Unreflector(ContextType plan) : plan(std::move(plan))
{
}

TypedLogicalOperator<InputFormatterLogicalOperator> Unreflector<TypedLogicalOperator<InputFormatterLogicalOperator>>::operator()(
    const Reflected& reflected, const ReflectionContext& context) const
{
    auto [id, descriptor, projectedFields] = context.unreflect<detail::ReflectedInputFormatterLogicalOperator>(reflected);
    auto children = plan->getChildrenFor(id, context);
    if (children.size() != 1)
    {
        throw CannotDeserialize("InputFormatterLogicalOperator requires exactly one child, but got {}", children.size());
    }
    if (descriptor.isNative())
    {
        throw CannotDeserialize("InputFormatterLogicalOperator cannot have the NATIVE format");
    }
    return InputFormatterLogicalOperator::create(std::move(descriptor), children.at(0), std::move(projectedFields));
}

}

uint64_t std::hash<NES::InputFormatterLogicalOperator>::operator()(const NES::InputFormatterLogicalOperator& op) const noexcept
{
    return std::hash<NES::Identifier>{}(op.descriptor.getInputFormatterType());
}
