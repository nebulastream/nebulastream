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

#include <Functions/ReflectLogicalFunction.hpp>

#include <cstddef>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{
namespace
{
/// The argument count comes from the user's query or a serialized plan, so a bad count is reported rather than asserted.
ReflectLogicalFunction create(std::vector<LogicalFunction> children)
{
    if (children.size() != ReflectLogicalFunction::ARITY)
    {
        throw CannotDeserialize("REFLECT expects {} arguments, but got {}", ReflectLogicalFunction::ARITY, children.size());
    }
    return ReflectLogicalFunction{std::move(children)};
}
}

ReflectLogicalFunction::ReflectLogicalFunction(std::vector<LogicalFunction> children)
    : dataType(DataTypeProvider::provideDataType(DataType::Type::UNDEFINED)), children(std::move(children))
{
    INVARIANT(this->children.size() == ARITY, "REFLECT requires {} children, but got {}", ARITY, this->children.size());
}

bool ReflectLogicalFunction::operator==(const ReflectLogicalFunction& rhs) const
{
    return children == rhs.children;
}

DataType ReflectLogicalFunction::getDataType() const
{
    return dataType;
}

LogicalFunction ReflectLogicalFunction::withInferredDataType(const Schema<Field, Unordered>& schema) const
{
    auto copy = *this;
    copy.children = children | std::views::transform([&](const LogicalFunction& child) { return child.withInferredDataType(schema); })
        | std::ranges::to<std::vector>();
    auto nullable = DataType::NULLABLE::NOT_NULLABLE;
    for (size_t index = 0; index < copy.children.size(); ++index)
    {
        const auto childType = copy.children.at(index).getDataType();
        if (not childType.isNumeric())
        {
            throw DifferentFieldTypeExpected("REFLECT expects numeric arguments, but argument {} is {}", index + 1, childType);
        }
        if (childType.nullable)
        {
            nullable = DataType::NULLABLE::IS_NULLABLE;
        }
    }
    copy.dataType = DataTypeProvider::provideDataType(DataType::Type::FLOAT64, nullable);
    return copy;
}

std::vector<LogicalFunction> ReflectLogicalFunction::getChildren() const
{
    return children;
}

ReflectLogicalFunction ReflectLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.size() == ARITY, "REFLECT requires {} children, but got {}", ARITY, children.size());
    auto copy = *this;
    copy.children = children;
    return copy;
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) part of the LogicalFunction concept
std::string_view ReflectLogicalFunction::getType() const
{
    return NAME;
}

std::string ReflectLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    const auto explained = children | std::views::transform([verbosity](const LogicalFunction& child) { return child.explain(verbosity); })
        | std::ranges::to<std::vector>();
    return fmt::format("{}({})", NAME, fmt::join(explained, ", "));
}

Reflected Reflector<ReflectLogicalFunction>::operator()(const ReflectLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedReflectLogicalFunction{.children = function.getChildren()});
}

ReflectLogicalFunction Unreflector<ReflectLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [children] = context.unreflect<detail::ReflectedReflectLogicalFunction>(reflected);
    return create(std::move(children));
}

LogicalFunctionRegistryReturnType ReflectLogicalFunction::createREFLECT(LogicalFunctionRegistryArguments arguments)
{
    return create(std::move(arguments.children));
}

}
