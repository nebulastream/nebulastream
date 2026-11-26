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

#include <Operators/Windows/Aggregations/UdfAggregationLogicalFunction.hpp>

#include <cstddef>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/hash/Hash.h>
#include <ErrorHandling.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{
UdfAggregationLogicalFunction::UdfAggregationLogicalFunction(std::string udfName, std::vector<AggregationFieldAccess> arguments)
    : udfName(std::move(udfName)), arguments(std::move(arguments))
{
    PRECONDITION(!this->arguments.empty(), "An aggregate UDF call needs at least one argument");
}

UdfAggregationLogicalFunction::UdfAggregationLogicalFunction(
    std::string udfName, std::optional<UdfDescriptor> descriptor, std::vector<AggregationFieldAccess> arguments)
    : udfName(std::move(udfName)), descriptor(std::move(descriptor)), arguments(std::move(arguments))
{
    PRECONDITION(!this->arguments.empty(), "An aggregate UDF call needs at least one argument");
}

std::string_view UdfAggregationLogicalFunction::getName() noexcept
{
    return NAME;
}

DataType UdfAggregationLogicalFunction::getAggregateType() const
{
    if (!descriptor.has_value())
    {
        return DataType{DataType::Type::UNDEFINED, DataType::NULLABLE::NOT_NULLABLE};
    }
    auto type = descriptor->getReturnType();
    type.nullable = false;
    return type;
}

bool UdfAggregationLogicalFunction::shallIncludeNullValues() noexcept
{
    return false;
}

AggregationFieldAccess UdfAggregationLogicalFunction::getInputFunction() const
{
    return arguments.front();
}

std::vector<AggregationFieldAccess> UdfAggregationLogicalFunction::getInputFunctions() const
{
    return arguments;
}

std::string UdfAggregationLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    if (verbosity == ExplainVerbosity::Short)
    {
        return fmt::format("{}()", udfName);
    }
    const auto argumentExplains = arguments
        | std::views::transform([verbosity](const auto& argument)
                                { return std::visit([verbosity](const auto& input) { return input->explain(verbosity); }, argument); })
        | std::ranges::to<std::vector>();
    return fmt::format("{}({})", udfName, fmt::join(argumentExplains, ", "));
}

bool UdfAggregationLogicalFunction::operator==(const UdfAggregationLogicalFunction& other) const
{
    return udfName == other.udfName && descriptor == other.descriptor && arguments == other.arguments;
}

UdfAggregationLogicalFunction UdfAggregationLogicalFunction::withDescriptor(UdfDescriptor newDescriptor) const
{
    return UdfAggregationLogicalFunction{udfName, std::move(newDescriptor), arguments};
}

UdfAggregationLogicalFunction UdfAggregationLogicalFunction::withInferredType(const Schema<Field, Unordered>& schema) const
{
    if (!descriptor.has_value())
    {
        throw UnknownUdf("Aggregate function {} was not resolved against the UDF catalog", udfName);
    }
    const auto& declared = descriptor->getArgTypes();
    if (declared.size() != arguments.size())
    {
        throw InvalidQuerySyntax("Aggregate function {} takes {} arguments, but got {}", udfName, declared.size(), arguments.size());
    }
    std::vector<AggregationFieldAccess> inferred;
    inferred.reserve(arguments.size());
    for (size_t position = 0; position < arguments.size(); ++position)
    {
        auto field = inferFieldAccess(arguments[position], schema);
        if (field->getDataType().type != declared[position].type)
        {
            throw InvalidQuerySyntax(
                "Aggregate function {}: argument {} ({}) is {}, but the function declares {}",
                udfName,
                position + 1,
                field->getField().getLastName(),
                field->getDataType(),
                declared[position]);
        }
        inferred.emplace_back(std::move(field));
    }
    return UdfAggregationLogicalFunction{udfName, descriptor, std::move(inferred)};
}

Reflected
Reflector<UdfAggregationLogicalFunction>::operator()(const UdfAggregationLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedUdfAggregationLogicalFunction{
            .udfName = function.getUdfName(), .descriptor = function.getDescriptor(), .arguments = function.getInputFunctions()});
}

UdfAggregationLogicalFunction
Unreflector<UdfAggregationLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [udfName, descriptor, arguments] = context.unreflect<detail::ReflectedUdfAggregationLogicalFunction>(reflected);
    if (arguments.empty())
    {
        throw CannotDeserialize("UdfAggregationLogicalFunction {} has no arguments", udfName);
    }
    return UdfAggregationLogicalFunction{std::move(udfName), std::move(descriptor), std::move(arguments)};
}
}

size_t std::hash<NES::UdfAggregationLogicalFunction>::operator()(const NES::UdfAggregationLogicalFunction& aggregationFunction) const noexcept
{
    size_t hash = std::hash<std::string>{}(aggregationFunction.getUdfName());
    for (const auto& argument : aggregationFunction.getInputFunctions())
    {
        hash = folly::hash::hash_combine(hash, argument);
    }
    return hash;
}
