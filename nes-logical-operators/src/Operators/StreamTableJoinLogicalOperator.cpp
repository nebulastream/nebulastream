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

#include <Operators/StreamTableJoinLogicalOperator.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <functional>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Hash.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

StreamTableJoinLogicalOperator::StreamTableJoinLogicalOperator(WeakLogicalOperator self, LogicalFunction joinFunction)
    : ManagedByOperator(std::move(self)), joinFunction(std::move(joinFunction))
{
}

StreamTableJoinLogicalOperator::StreamTableJoinLogicalOperator(
    WeakLogicalOperator self, std::array<LogicalOperator, 2> children, LogicalFunction joinFunction)
    : ManagedByOperator(std::move(self)), joinFunction(std::move(joinFunction))
{
    setChildren(std::move(children));
    inferLocalSchema();
}

TypedLogicalOperator<StreamTableJoinLogicalOperator> StreamTableJoinLogicalOperator::create(LogicalFunction joinFunction)
{
    return TypedLogicalOperator<StreamTableJoinLogicalOperator>{std::move(joinFunction)};
}

TypedLogicalOperator<StreamTableJoinLogicalOperator>
StreamTableJoinLogicalOperator::create(std::array<LogicalOperator, 2> children, LogicalFunction joinFunction)
{
    return TypedLogicalOperator<StreamTableJoinLogicalOperator>{std::move(children), std::move(joinFunction)};
}

void StreamTableJoinLogicalOperator::inferLocalSchema()
{
    PRECONDITION(children.has_value(), "Children not set when inferring stream-table join schema");

    const auto inputFields = *children | std::views::transform([](const auto& child) { return child.getOutputSchema(); }) | std::views::join
        | std::ranges::to<std::vector>();
    auto inputSchema = Schema<Field, Unordered>::tryCreateCollisionFree(inputFields);
    if (!inputSchema.has_value())
    {
        throw CannotInferSchema(
            "Found collisions in stream-table join input schemas: " + Schema<Field, Unordered>::createCollisionString(inputSchema.error()));
    }

    joinFunction = joinFunction.withInferredDataType(inputSchema.value());
    if (not joinFunction.getDataType().isType(DataType::Type::BOOLEAN))
    {
        throw CannotInferSchema("the stream-table join ON expression is not a valid predicate");
    }

    const auto outputFields
        = inputFields | std::views::transform([](const Field& field) { return field.unbound(); }) | std::ranges::to<std::vector>();
    auto inferredOutputSchema = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(outputFields);
    INVARIANT(inferredOutputSchema.has_value(), "Input schema was collision free but unbound output schema was not");
    outputSchema = std::move(inferredOutputSchema.value());
}

LogicalFunction StreamTableJoinLogicalOperator::getJoinFunction() const
{
    return joinFunction;
}

LogicalOperator StreamTableJoinLogicalOperator::getStreamChild() const
{
    PRECONDITION(children.has_value(), "Stream child not set on stream-table join");
    return children.value().front();
}

LogicalOperator StreamTableJoinLogicalOperator::getTableChild() const
{
    PRECONDITION(children.has_value(), "Table child not set on stream-table join");
    return children.value().back();
}

StreamTableJoinLogicalOperator::TableInputRole StreamTableJoinLogicalOperator::resolveTableInputRole(const LogicalOperator& op, bool direct)
{
    if (op.tryGetAs<StreamTableJoinLogicalOperator>())
    {
        return TableInputRole::Streaming;
    }
    if (const auto source = op.tryGetAs<SourceDescriptorLogicalOperator>())
    {
        const auto descriptor = source.value()->getSourceDescriptor();
        if (descriptor.isRefreshable())
        {
            if (direct && descriptor.getSourceType() == Identifier::parse("File"))
            {
                return TableInputRole::RefreshableFile;
            }
            return TableInputRole::UnsupportedRefreshable;
        }
    }
    if (std::ranges::any_of(
            op.getChildren(), [](const auto& child) { return resolveTableInputRole(child, false) != TableInputRole::Streaming; }))
    {
        return TableInputRole::UnsupportedRefreshable;
    }
    return TableInputRole::Streaming;
}

void StreamTableJoinLogicalOperator::setChildren(std::array<LogicalOperator, 2> newChildren)
{
    tableInputRole = resolveTableInputRole(newChildren.back(), true);
    children = std::move(newChildren);
}

std::optional<SourceDescriptor> StreamTableJoinLogicalOperator::getRefreshableTableSource() const
{
    PRECONDITION(children.has_value(), "Children not set when accessing stream-table join children");
    if (tableInputRole == TableInputRole::UnsupportedRefreshable)
    {
        throw UnsupportedQuery("Refreshable JOIN TABLE requires one File source without intervening operators");
    }
    if (tableInputRole == TableInputRole::RefreshableFile)
    {
        return getTableChild().getAs<SourceDescriptorLogicalOperator>()->getSourceDescriptor();
    }
    return std::nullopt;
}

bool StreamTableJoinLogicalOperator::operator==(const StreamTableJoinLogicalOperator& rhs) const
{
    return joinFunction == rhs.joinFunction && outputSchema == rhs.outputSchema && traitSet == rhs.traitSet;
}

StreamTableJoinLogicalOperator StreamTableJoinLogicalOperator::withTraitSet(TraitSet newTraitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(newTraitSet);
    return copy;
}

TraitSet StreamTableJoinLogicalOperator::getTraitSet() const
{
    return traitSet;
}

Schema<Field, Unordered> StreamTableJoinLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "Accessed stream-table join schema before inference");
    return bindToOperator(self.lock(), outputSchema.value());
}

StreamTableJoinLogicalOperator StreamTableJoinLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> newChildren) const
{
    PRECONDITION(newChildren.size() == 2, "Stream-table join requires exactly two children");
    auto copy = *this;
    copy.setChildren({std::move(newChildren.at(0)), std::move(newChildren.at(1))});
    return copy;
}

StreamTableJoinLogicalOperator StreamTableJoinLogicalOperator::withChildren(std::vector<LogicalOperator> newChildren) const
{
    auto copy = withChildrenUnsafe(std::move(newChildren));
    copy.inferLocalSchema();
    return copy;
}

std::vector<LogicalOperator> StreamTableJoinLogicalOperator::getChildren() const
{
    if (!children.has_value())
    {
        return {};
    }
    return children.value() | std::ranges::to<std::vector>();
}

std::string StreamTableJoinLogicalOperator::explain(const ExplainVerbosity verbosity, const OperatorId id) const
{
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format(
            "StreamTableJoin(opId: {}, joinFunction: {}, traitSet: {})", id, joinFunction.explain(verbosity), traitSet.explain(verbosity));
    }
    return fmt::format("StreamTableJoin({})", joinFunction.explain(verbosity));
}

std::string_view StreamTableJoinLogicalOperator::getName() noexcept
{
    return NAME;
}

StreamTableJoinLogicalOperator StreamTableJoinLogicalOperator::withInferredSchema() const
{
    auto copy = *this;
    copy.setChildren({getStreamChild().withInferredSchema(), getTableChild().withInferredSchema()});
    copy.inferLocalSchema();
    return copy;
}

std::vector<LogicalOperator> streamingInputs(const LogicalOperator& op)
{
    if (const auto join = op.tryGetAs<StreamTableJoinLogicalOperator>(); join && join.value()->getRefreshableTableSource())
    {
        return {join.value()->getStreamChild()};
    }
    return op.getChildren();
}

Reflected Reflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>::operator()(
    const TypedLogicalOperator<StreamTableJoinLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedStreamTableJoinLogicalOperator{.operatorId = op.getId(), .joinFunction = op->getJoinFunction()});
}

Unreflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>::Unreflector(ContextType operatorMapping)
    : plan(std::move(operatorMapping))
{
}

TypedLogicalOperator<StreamTableJoinLogicalOperator> Unreflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>::operator()(
    const Reflected& reflected, const ReflectionContext& context) const
{
    const auto data = context.unreflect<detail::ReflectedStreamTableJoinLogicalOperator>(reflected);
    const auto children = plan->getChildrenFor(data.operatorId, context);
    PRECONDITION(children.size() == 2, "Reflected stream-table join requires exactly two children");
    return StreamTableJoinLogicalOperator::create(std::array{children.at(0), children.at(1)}, data.joinFunction);
}

}

std::size_t std::hash<NES::StreamTableJoinLogicalOperator>::operator()(const NES::StreamTableJoinLogicalOperator& op) const noexcept
{
    return NES::Hash{}(op.joinFunction);
}
