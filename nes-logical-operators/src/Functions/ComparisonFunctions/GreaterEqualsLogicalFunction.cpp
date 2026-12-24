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

#include <Functions/ComparisonFunctions/GreaterEqualsLogicalFunction.hpp>

#include <algorithm>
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
#include <Serialization/DataTypeSerializationUtil.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

GreaterEqualsLogicalFunction::GreaterEqualsLogicalFunction(LogicalFunction left, LogicalFunction right)
    : left(std::move(left)), right(std::move(right))
{
}

bool GreaterEqualsLogicalFunction::operator==(const GreaterEqualsLogicalFunction& rhs) const
{
    return *left == *rhs.left and *right == *rhs.right;
}

std::string GreaterEqualsLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    return fmt::format("{} >= {}", left.explain(verbosity), right.explain(verbosity));
}

DataType GreaterEqualsLogicalFunction::getDataType() const
{
    return dataType;
};

LogicalFunction GreaterEqualsLogicalFunction::withInferredDataType(TypeInferenceContext& context) const
{
    auto copy = *this;
    copy.left = context.inferType(copy.left);
    copy.right = context.inferType(copy.right);
    if (!copy.left.getDataType().isNumeric() || !copy.right.getDataType().isNumeric())
    {
        throw CannotInferStamp(
            "Can only apply greater equals to two functions with numeric data types, but got left: {}, right: {}", copy.left, copy.right);
    }
    /// Nominal typing: Values of a named data type can only be compared with values of the same named data type.
    if (copy.left.getDataType() != copy.right.getDataType() && not copy.left.getDataType().join(copy.right.getDataType()).has_value())
    {
        throw CannotInferStamp("Could not join data types of input functions, left: {}, right: {}", copy.left, copy.right);
    }
    copy.dataType = DataTypeProvider::provideDataType(DataType::Type::BOOLEAN);
    copy.dataType.nullable = std::ranges::any_of(copy.getChildren(), [](const auto& child) { return child.getDataType().nullable; });
    return copy;
};

std::vector<LogicalFunction> GreaterEqualsLogicalFunction::getChildren() const
{
    return {left, right};
};

GreaterEqualsLogicalFunction GreaterEqualsLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.size() == 2, "GreaterEqualsLogicalFunction requires exactly two children, but got {}", children.size());
    auto copy = *this;
    copy.left = children[0];
    copy.right = children[1];
    return copy;
};

std::string_view GreaterEqualsLogicalFunction::getType() const
{
    return NAME;
}

Reflected
Reflector<GreaterEqualsLogicalFunction>::operator()(const GreaterEqualsLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedGreaterEqualsLogicalFunction{.left = function.left, .right = function.right});
}

GreaterEqualsLogicalFunction
Unreflector<GreaterEqualsLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [left, right] = context.unreflect<detail::ReflectedGreaterEqualsLogicalFunction>(reflected);
    return {std::move(left), std::move(right)};
}

LogicalFunctionRegistryReturnType GreaterEqualsLogicalFunction::createGreaterEquals(LogicalFunctionRegistryArguments arguments)
{
    if (arguments.children.size() != 2)
    {
        throw CannotDeserialize("GreaterEqualsLogicalFunction requires exactly two children, but got {}", arguments.children.size());
    }
    return GreaterEqualsLogicalFunction(arguments.children[0], arguments.children[1]);
}

}
