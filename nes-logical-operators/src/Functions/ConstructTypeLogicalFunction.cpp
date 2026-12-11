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

#include <Functions/ConstructTypeLogicalFunction.hpp>

#include <algorithm>
#include <cstddef>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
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

std::vector<std::pair<Identifier, DataType>> getConstructorSignature(const DataType& dataType)
{
    if (dataType.type == DataType::Type::STRUCT)
    {
        /// Composite type.
        return dataType.fields;
    }
    /// Named leaf data type. Expects a single value of its underlying type.
    return {
        {Identifier::parse("value"),
         DataType{dataType.type, dataType.nullable ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE}}};
}

ConstructTypeLogicalFunction::ConstructTypeLogicalFunction(DataType valueType, std::vector<LogicalFunction> children)
    : valueType(std::move(valueType)), children(std::move(children))
{
}

bool ConstructTypeLogicalFunction::operator==(const ConstructTypeLogicalFunction& rhs) const
{
    return valueType == rhs.valueType && children == rhs.children;
}

DataType ConstructTypeLogicalFunction::getDataType() const
{
    return valueType;
}

ConstructTypeLogicalFunction ConstructTypeLogicalFunction::withDataType(const DataType& dataType) const
{
    auto copy = *this;
    copy.valueType = dataType;
    return copy;
}

LogicalFunction ConstructTypeLogicalFunction::withInferredDataType(const Schema<Field, Unordered>& schema) const
{
    auto newChildren = children | std::views::transform([&schema](const auto& child) { return child.withInferredDataType(schema); })
        | std::ranges::to<std::vector>();

    const auto constructorSignature = getConstructorSignature(valueType);

    if (newChildren.size() != constructorSignature.size())
    {
        throw DifferentFieldTypeExpected(
            "DataType constructor for {} expects {} arguments, got {}",
            valueType.getTypeName(),
            constructorSignature.size(),
            newChildren.size());
    }

    /// Each child must exactly produce the corresponding type of the constructor signature.
    for (size_t i = 0; i < newChildren.size(); ++i)
    {
        const auto& [fieldName, fieldType] = constructorSignature.at(i);
        auto childType = newChildren.at(i).getDataType();
        if (childType != fieldType)
        {
            throw DifferentFieldTypeExpected(
                "DataType constructor for {}: Field '{}' expects value of type {}, got {}",
                valueType.typeName,
                fieldName,
                fieldType,
                childType);
        }
    }

    auto resolved = valueType;
    resolved.nullable
        = valueType.nullable || std::ranges::any_of(newChildren, [](const auto& child) { return child.getDataType().nullable; });

    /// Desugar to CastToType for named leaf types.
    /// ConstructTypePhysicalFunction will exclusively produce struct data types.
    if (valueType.type == DataType::Type::STRUCT)
    {
        return ConstructTypeLogicalFunction{resolved, std::move(newChildren)};
    }
    return CastToTypeLogicalFunction{valueType, newChildren.at(0)};
}

std::vector<LogicalFunction> ConstructTypeLogicalFunction::getChildren() const
{
    return children;
}

ConstructTypeLogicalFunction ConstructTypeLogicalFunction::withChildren(const std::vector<LogicalFunction>& newChildren) const
{
    auto copy = *this;
    copy.children = newChildren;
    return copy;
}

std::string_view ConstructTypeLogicalFunction::getType() const
{
    return NAME;
}

std::string ConstructTypeLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    auto childStrings
        = children | std::views::transform([&](const auto& child) { return child.explain(verbosity); }) | std::ranges::to<std::vector>();
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format("ConstructType({}({}))", valueType.typeName, fmt::join(childStrings, ", "));
    }
    return fmt::format("{}({})", valueType.typeName, fmt::join(childStrings, ", "));
}

Reflected
Reflector<ConstructTypeLogicalFunction>::operator()(const ConstructTypeLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedConstructTypeLogicalFunction{.valueType = function.getDataType(), .children = function.getChildren()});
}

ConstructTypeLogicalFunction
Unreflector<ConstructTypeLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [valueType, children] = context.unreflect<detail::ReflectedConstructTypeLogicalFunction>(reflected);
    return ConstructTypeLogicalFunction{std::move(valueType), std::move(children)};
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
LogicalFunctionRegistryReturnType ConstructTypeLogicalFunction::createConstructType(LogicalFunctionRegistryArguments)
{
    PRECONDITION(false, "ConstructTypeLogicalFunction is built directly via parser or via reflection, not the registry");
    std::unreachable();
}
}
