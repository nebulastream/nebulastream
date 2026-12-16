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

#include <Operators/DeltaLogicalOperator.hpp>

#include <optional>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/hash/Hash.h>

#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Traits/Trait.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

DeltaLogicalOperator::DeltaLogicalOperator(WeakLogicalOperator self, std::vector<DeltaExpression> deltaExpressions)
    : ManagedByOperator(std::move(self)), deltaExpressions(std::move(deltaExpressions))
{
}

std::string_view DeltaLogicalOperator::getName() const noexcept
{
    return NAME;
}

const std::vector<DeltaLogicalOperator::DeltaExpression>& DeltaLogicalOperator::getDeltaExpressions() const
{
    return deltaExpressions;
}

bool DeltaLogicalOperator::operator==(const DeltaLogicalOperator& rhs) const
{
    return deltaExpressions == rhs.deltaExpressions && outputSchema == rhs.outputSchema && traitSet == rhs.traitSet;
}

std::string DeltaLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId opId) const
{
    const auto explainedExpressions = deltaExpressions
        | std::views::transform(
                                          [verbosity](const auto& expression)
                                          {
                                              const auto& [alias, function] = expression;
                                              return fmt::format("{} as {}", function.explain(verbosity), alias);
                                          });
    std::stringstream builder;
    builder << "DELTA(";
    if (verbosity == ExplainVerbosity::Debug)
    {
        builder << "opId: " << opId << ", ";
        if (outputSchema.has_value())
        {
            builder << "schema: " << outputSchema.value() << ", ";
        }
    }
    builder << "fields: [" << fmt::format("{}", fmt::join(explainedExpressions, ", ")) << "]";
    if (verbosity == ExplainVerbosity::Debug)
    {
        builder << fmt::format(", traitSet: {}", traitSet.explain(verbosity));
    }
    builder << ")";
    return builder.str();
}

DataType DeltaLogicalOperator::toSignedType(const DataType& inputType)
{
    const auto nullable = inputType.nullable ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE;
    switch (inputType.type)
    {
        case DataType::Type::UINT8:
        case DataType::Type::INT8:
            return DataType{DataType::Type::INT8, nullable};
        case DataType::Type::UINT16:
        case DataType::Type::INT16:
            return DataType{DataType::Type::INT16, nullable};
        case DataType::Type::UINT32:
        case DataType::Type::INT32:
            return DataType{DataType::Type::INT32, nullable};
        case DataType::Type::UINT64:
        case DataType::Type::INT64:
            return DataType{DataType::Type::INT64, nullable};
        case DataType::Type::FLOAT32:
            return DataType{DataType::Type::FLOAT32, nullable};
        case DataType::Type::FLOAT64:
            return DataType{DataType::Type::FLOAT64, nullable};
        default:
            throw CannotInferSchema("Delta operator requires a numeric field type");
    }
}

void DeltaLogicalOperator::inferLocalSchema()
{
    const auto input = getChild().getOutputSchema();
    auto fields = input | RangeUnbinder{} | std::ranges::to<std::vector>();
    for (auto& [alias, function] : deltaExpressions)
    {
        function = function.withInferredDataType(input);
        fields.emplace_back(alias, toSignedType(function.getDataType()));
    }
    auto schema = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(fields);
    if (!schema)
    {
        throw CannotInferSchema(
            "Duplicate DELTA field names: {}", Schema<UnqualifiedUnboundField, Unordered>::createCollisionString(schema.error()));
    }
    outputSchema = std::move(schema).value();
}

DeltaLogicalOperator DeltaLogicalOperator::withInferredSchema() const
{
    if (!child)
    {
        throw CannotInferSchema("Delta requires an input");
    }
    return withChildren({child->withInferredSchema()});
}

TraitSet DeltaLogicalOperator::getTraitSet() const
{
    return traitSet;
}

DeltaLogicalOperator DeltaLogicalOperator::withTraitSet(TraitSet traitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(traitSet);
    return copy;
}

DeltaLogicalOperator DeltaLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "Delta requires one child, got {}", children.size());
    auto copy = *this;
    copy.child = std::move(children.front());
    return copy;
}

DeltaLogicalOperator DeltaLogicalOperator::withChildren(std::vector<LogicalOperator> children) const
{
    auto copy = withChildrenUnsafe(std::move(children));
    copy.inferLocalSchema();
    return copy;
}

Schema<Field, Unordered> DeltaLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "Delta schema has not been inferred");
    return bindToOperator(self.lock(), outputSchema.value());
}

Schema<Field, Ordered> DeltaLogicalOperator::getOrderedOutputSchema(const ChildOutputOrderProvider orderProvider) const
{
    auto fields = orderProvider(getChild()) | RangeUnbinder{} | std::ranges::to<std::vector>();
    for (const auto& [alias, function] : deltaExpressions)
    {
        fields.emplace_back(alias, toSignedType(function.getDataType()));
    }
    return fields | RangeBinder{self.lock()} | std::ranges::to<Schema<Field, Ordered>>();
}

std::vector<LogicalOperator> DeltaLogicalOperator::getChildren() const
{
    if (child)
    {
        return {*child};
    }
    return {};
}

LogicalOperator DeltaLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Delta requires a child");
    return child.value();
}

Reflected Reflector<TypedLogicalOperator<DeltaLogicalOperator>>::operator()(
    const TypedLogicalOperator<DeltaLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedDeltaLogicalOperator{.child = op->getChild(), .deltaExpressions = op->getDeltaExpressions()});
}

TypedLogicalOperator<DeltaLogicalOperator>
Unreflector<TypedLogicalOperator<DeltaLogicalOperator>>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [child, expressions] = context.unreflect<detail::ReflectedDeltaLogicalOperator>(reflected);
    if (expressions.empty())
    {
        throw CannotDeserialize("Delta requires at least one expression");
    }
    return TypedLogicalOperator<DeltaLogicalOperator>{std::move(expressions)}.withChildren({std::move(child)});
}
}

std::size_t std::hash<NES::DeltaLogicalOperator>::operator()(const NES::DeltaLogicalOperator& op) const noexcept
{
    const auto& expressions = op.getDeltaExpressions();
    return folly::hash::hash_range(expressions.begin(), expressions.end(), 0, folly::hash::StdHasher{});
}
