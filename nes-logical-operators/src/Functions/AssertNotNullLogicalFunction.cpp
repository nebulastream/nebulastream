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

#include <Functions/AssertNotNullLogicalFunction.hpp>

#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

AssertNotNullLogicalFunction::AssertNotNullLogicalFunction(LogicalFunction child) : child(std::move(child))
{
}

bool AssertNotNullLogicalFunction::operator==(const AssertNotNullLogicalFunction& rhs) const
{
    return child == rhs.child;
}

std::string AssertNotNullLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    return fmt::format("ASSERT_NOT_NULL({})", child.explain(verbosity));
}

LogicalFunction AssertNotNullLogicalFunction::withInferredDataType(const Schema<Field, Unordered>& schema) const
{
    auto copy = *this;
    copy.child = child.withInferredDataType(schema);
    copy.dataType = copy.child.getDataType();
    copy.dataType.nullable = false;
    return copy;
}

DataType AssertNotNullLogicalFunction::getDataType() const
{
    return dataType;
};

std::vector<LogicalFunction> AssertNotNullLogicalFunction::getChildren() const
{
    return {child};
};

AssertNotNullLogicalFunction AssertNotNullLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.size() == 1, "AssertNotNullLogicalFunction requires exactly one child, but got {}", children.size());
    auto copy = *this;
    copy.child = children[0];
    return copy;
};

std::string_view AssertNotNullLogicalFunction::getType() const
{
    return NAME;
}

Reflected
Reflector<AssertNotNullLogicalFunction>::operator()(const AssertNotNullLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedAssertNotNullLogicalFunction{.child = function.child});
}

AssertNotNullLogicalFunction
Unreflector<AssertNotNullLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [child] = context.unreflect<detail::ReflectedAssertNotNullLogicalFunction>(reflected);
    return AssertNotNullLogicalFunction(std::move(child));
}

/// NOLINTNEXTLINE(readability-identifier-naming, readability-convert-member-functions-to-static)
LogicalFunctionRegistryReturnType AssertNotNullLogicalFunction::createASSERT_NOT_NULL(LogicalFunctionRegistryArguments arguments)
{
    if (arguments.children.size() != 1)
    {
        throw CannotDeserialize("ASSERT_NOT_NULL requires exactly one argument, but got {}", arguments.children.size());
    }
    return AssertNotNullLogicalFunction(arguments.children.back());
}

}
