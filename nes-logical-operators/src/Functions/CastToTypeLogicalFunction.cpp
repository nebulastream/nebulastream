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

#include <Functions/CastToTypeLogicalFunction.hpp>

#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/VarSizedToNumericLogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/DataTypeSerializationUtil.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

CastToTypeLogicalFunction::CastToTypeLogicalFunction(const DataType dataType, LogicalFunction child)
    : castToType(dataType), child(std::move(child))
{
}

bool CastToTypeLogicalFunction::operator==(const CastToTypeLogicalFunction& rhs) const
{
    return this->castToType == rhs.castToType && *this->child == *rhs.child;
}

DataType CastToTypeLogicalFunction::getDataType() const
{
    return castToType;
}

CastToTypeLogicalFunction CastToTypeLogicalFunction::withDataType(const DataType& dataType) const
{
    auto copy = *this;
    copy.castToType = dataType;
    return copy;
}

LogicalFunction CastToTypeLogicalFunction::withInferredDataType(TypeInferenceContext& context) const
{
    auto inferredChild = context.inferType(child);
    auto childDataType = inferredChild.getDataType();

    /// If the child is VARSIZED and the target is numeric, delegate to VarSizedToNumericLogicalFunction
    if (childDataType.type == DataType::Type::VARSIZED && castToType.isNumeric())
    {
        return VarSizedToNumericLogicalFunction{inferredChild, castToType}.withInferredDataType(context);
    }

    auto copy = *this;
    copy.child = inferredChild;
    /// A cast of NULL is NULL, so the result is nullable if the child is nullable.
    copy.castToType.nullable = childDataType.nullable;
    return copy;
}

std::vector<LogicalFunction> CastToTypeLogicalFunction::getChildren() const
{
    return {child};
}

CastToTypeLogicalFunction CastToTypeLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.size() == 1, "CastToTypeLogicalFunction requires exactly one child, but got {}", children.size());
    auto copy = *this;
    copy.child = children[0];
    return copy;
}

std::string_view CastToTypeLogicalFunction::getType() const
{
    return NAME;
}

std::string CastToTypeLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    return fmt::format(
        "CAST({} AS {}{})", child.explain(verbosity), magic_enum::enum_name(castToType.type), castToType.nullable ? " NULLABLE" : "");
}

LogicalFunctionRegistryReturnType CastToTypeLogicalFunction::createCastToType(const LogicalFunctionRegistryArguments& arguments)
{
    if (arguments.children.size() != 1)
    {
        throw CannotDeserialize("CastToTypeLogicalFunction requires exactly one child, but got {}", arguments.children.size());
    }
    PRECONDITION(false, "Operator is only build directly via parser or via reflection, not using the registry");
    std::unreachable();
}

Reflected
Reflector<CastToTypeLogicalFunction>::operator()(const CastToTypeLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedCastToTypeLogicalFunction{
            .child = function.getChildren()[0],
            .castToType = function.getDataType(),
        });
}

CastToTypeLogicalFunction
Unreflector<CastToTypeLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [childFunction, castToType] = context.unreflect<detail::ReflectedCastToTypeLogicalFunction>(reflected);
    return CastToTypeLogicalFunction{castToType, childFunction};
}

}
