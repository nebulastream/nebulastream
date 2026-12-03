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
#include <AsyncDelayLogicalOperator.hpp>

#include <cstddef>
#include <functional>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/CheckedInteger.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/OperatorAsScalarFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/AsyncLoweringContext.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/CheckedDeadline.hpp>
#include <Util/PlanRenderer.hpp>
#include <folly/hash/Hash.h>
#include <AsyncDelayAsyncOperator.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
void validateDelay(const LogicalFunction& value, const LogicalFunction& millis)
{
    PRECONDITION(!value.getDataType().isType(DataType::Type::UNDEFINED), "ASYNC_DELAY value type must be resolved before validation");
    if (const auto literal = value.tryGetAs<ConstantValueLogicalFunction>())
    {
        if (const auto constant = RuntimeValue::fromLiteral(value.getDataType(), literal.value()->getConstantValue()); !constant)
        {
            throw InvalidLiteral("Invalid ASYNC_DELAY constant value: {}", constant.error().what());
        }
    }
    const auto millisType = millis.getDataType();
    if (!millisType.isInteger() || millisType.nullable)
    {
        throw DifferentFieldTypeExpected("ASYNC_DELAY delay in milliseconds must be a non-nullable integer");
    }
    if (const auto literal = millis.tryGetAs<ConstantValueLogicalFunction>())
    {
        const auto constant = RuntimeValue::fromLiteral(millisType, literal.value()->getConstantValue());
        if (!constant)
        {
            throw InvalidLiteral("Invalid ASYNC_DELAY constant argument: {}", constant.error().what());
        }
        const auto duration = checkedUnsignedIntegerOption(constant->view(), "ASYNC_DELAY millis");
        if (!duration || !CheckedSteadyDuration::create(*duration, "ASYNC_DELAY"))
        {
            throw InvalidLiteral("ASYNC_DELAY constant delay must be a representable non-negative integer");
        }
    }
}
}

AsyncDelayLogicalOperator::AsyncDelayLogicalOperator(
    WeakLogicalOperator self, LogicalOperator child, LogicalFunction value, LogicalFunction millis)
    : ManagedByOperator(std::move(self)), child(std::move(child)), value(std::move(value)), millis(std::move(millis))
{
    inferLocalSchema();
}

TypedLogicalOperator<AsyncDelayLogicalOperator>
AsyncDelayLogicalOperator::create(LogicalOperator child, LogicalFunction value, LogicalFunction millis)
{
    return TypedLogicalOperator<AsyncDelayLogicalOperator>{std::move(child), std::move(value), std::move(millis)};
}

AsyncOperator AsyncDelayLogicalOperator::lowerToAsync(const AsyncDelayLogicalOperator& op, AsyncLoweringContext& context)
{
    return AsyncDelayAsyncOperator{context.lower(op.value), context.lower(op.millis)};
}

/// NOLINTBEGIN(readability-convert-member-functions-to-static) — satisfies OperatorAsScalarFunctionConcept
std::optional<Identifier> AsyncDelayLogicalOperator::AsScalarFunction::inferResultName(const std::vector<LogicalFunction>&) const
{
    return Identifier::parse("value");
}

DataType AsyncDelayLogicalOperator::AsScalarFunction::inferResultType(const std::vector<LogicalFunction>& arguments) const
{
    if (arguments.size() != 2)
    {
        throw InvalidQuerySyntax("ASYNC_DELAY takes (value, millis)");
    }
    validateDelay(arguments.at(0), arguments.at(1));
    return arguments.at(0).getDataType();
}

LogicalOperator
AsyncDelayLogicalOperator::AsScalarFunction::createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const
{
    PRECONDITION(arguments.size() == 2, "ASYNC_DELAY arity must be validated before lifting");
    return create(std::move(child), arguments.at(0), arguments.at(1));
}

std::optional<std::vector<LogicalFunction>>
AsyncDelayLogicalOperator::AsScalarFunction::getArgumentsFromOperator(const LogicalOperator& op) const
{
    if (const auto invocation = op.tryGetAs<AsyncDelayLogicalOperator>())
    {
        return std::vector<LogicalFunction>{invocation.value()->value, invocation.value()->millis};
    }
    return std::nullopt;
}

/// NOLINTEND(readability-convert-member-functions-to-static)

static_assert(OperatorAsScalarFunctionConcept<AsyncDelayLogicalOperator::AsScalarFunction>);

bool AsyncDelayLogicalOperator::operator==(const AsyncDelayLogicalOperator& other) const
{
    return StructuralFunctionEqual{}(value, other.value) && StructuralFunctionEqual{}(millis, other.millis)
        && outputSchema == other.outputSchema && traitSet == other.traitSet;
}

void AsyncDelayLogicalOperator::inferLocalSchema()
{
    const auto input = child.getOutputSchema();
    TypeInferenceContext context{input};
    value = context.inferType(value);
    millis = context.inferType(millis);
    validateDelay(value, millis);
    auto fields = input | RangeUnbinder{} | std::ranges::to<std::vector>();
    fields.emplace_back(Identifier::parse("value"), value.getDataType());
    auto schema = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(fields);
    if (!schema)
    {
        throw CannotInferSchema(
            "AsyncDelay result fields collide; use a projection to rename fields: {}",
            Schema<UnqualifiedUnboundField, Unordered>::createCollisionString(schema.error()));
    }
    outputSchema = std::move(schema).value();
}

AsyncDelayLogicalOperator AsyncDelayLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "AsyncDelay requires exactly one child");
    auto copy = *this;
    copy.child = std::move(children.front());
    return copy;
}

AsyncDelayLogicalOperator AsyncDelayLogicalOperator::withChildren(std::vector<LogicalOperator> children) const
{
    auto copy = withChildrenUnsafe(std::move(children));
    copy.inferLocalSchema();
    return copy;
}

AsyncDelayLogicalOperator AsyncDelayLogicalOperator::withInferredSchema() const
{
    return withChildren({child.withInferredSchema()});
}

AsyncDelayLogicalOperator AsyncDelayLogicalOperator::withTraitSet(TraitSet traits) const
{
    auto copy = *this;
    copy.traitSet = std::move(traits);
    return copy;
}

Schema<Field, Unordered> AsyncDelayLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "AsyncDelay schema has not been inferred");
    return bindToOperator(self.lock(), *outputSchema);
}

Schema<Field, Ordered> AsyncDelayLogicalOperator::getOrderedOutputSchema(ChildOutputOrderProvider orderProvider) const
{
    auto fields = orderProvider(child) | RangeUnbinder{} | std::ranges::to<std::vector>();
    fields.emplace_back(Identifier::parse("value"), value.getDataType());
    auto schema = Schema<UnqualifiedUnboundField, Ordered>::tryCreateCollisionFree(std::move(fields));
    INVARIANT(schema.has_value(), "AsyncDelay ordered output schema cannot collide after inferLocalSchema");
    return bindToOperator(self.lock(), std::move(schema).value());
}

std::string AsyncDelayLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId) const
{
    return "ASYNC ASYNC_DELAY(args: [" + value.explain(verbosity) + ", " + millis.explain(verbosity) + "], outputs: [VALUE])";
}

Reflected Reflector<TypedLogicalOperator<AsyncDelayLogicalOperator>>::operator()(
    const TypedLogicalOperator<AsyncDelayLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedAsyncDelayLogicalOperator{.child = op->getChild(), .value = op->getValue(), .millis = op->getMillis()});
}

TypedLogicalOperator<AsyncDelayLogicalOperator>
Unreflector<TypedLogicalOperator<AsyncDelayLogicalOperator>>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto value = context.unreflect<detail::ReflectedAsyncDelayLogicalOperator>(reflected);
    return AsyncDelayLogicalOperator::create(std::move(value.child), std::move(value.value), std::move(value.millis));
}
}

size_t std::hash<NES::AsyncDelayLogicalOperator>::operator()(const NES::AsyncDelayLogicalOperator& op) const noexcept
{
    return folly::hash::hash_combine(0, NES::StructuralFunctionHash{}(op.getValue()), NES::StructuralFunctionHash{}(op.getMillis()));
}
