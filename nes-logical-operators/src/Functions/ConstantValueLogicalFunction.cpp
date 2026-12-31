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

#include <Functions/ConstantValueLogicalFunction.hpp>

#include <cstdint>
#include <limits>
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
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{
namespace
{
/// Integer literals are signed whenever possible.
DataType inferIntegerLiteralDataType(const std::string_view literal)
{
    if (const auto value = from_chars<int64_t>(literal))
    {
        const auto fitsInt32 = *value >= std::numeric_limits<int32_t>::min() and *value <= std::numeric_limits<int32_t>::max();
        return DataTypeProvider::provideDataType(fitsInt32 ? DataType::Type::INT32 : DataType::Type::INT64);
    }
    from_chars_with_exception<uint64_t>(literal);
    return DataTypeProvider::provideDataType(DataType::Type::UINT64);
}

LogicalFunction adaptLiteralToUnsignedOperand(const LogicalFunction& original, LogicalFunction inferred, const LogicalFunction& other)
{
    const auto literal = original.tryGetAs<ConstantValueLogicalFunction>();
    if (literal and literal->get().getDataType().isType(DataType::Type::UNDEFINED) and inferred.getDataType().isInteger()
        and not literal->get().getConstantValue().starts_with('-') and other.getDataType().isType(DataType::Type::UINT64))
    {
        return literal->get().withDataType(DataTypeProvider::provideDataType(DataType::Type::UINT64));
    }
    return inferred;
}

DataType inferConstantValueDataType(const std::string_view literal)
{
    if (literal.size() >= 2 and literal.front() == '\'' and literal.back() == '\'')
    {
        return DataTypeProvider::provideDataType(DataType::Type::VARSIZED);
    }
    if (literal == "TRUE" or literal == "FALSE" or literal == "true" or literal == "false")
    {
        return DataTypeProvider::provideDataType(DataType::Type::BOOLEAN);
    }
    try
    {
        return inferIntegerLiteralDataType(literal);
    }
    catch (const Exception&)
    {
        from_chars_with_exception<double>(literal);
        return DataTypeProvider::provideDataType(DataType::Type::FLOAT64);
    }
}
}

std::pair<LogicalFunction, LogicalFunction>
inferArithmeticOperands(const LogicalFunction& left, const LogicalFunction& right, TypeInferenceContext& context)
{
    const auto inferredLeft = context.inferType(left);
    const auto inferredRight = context.inferType(right);
    return {
        adaptLiteralToUnsignedOperand(left, inferredLeft, inferredRight),
        adaptLiteralToUnsignedOperand(right, inferredRight, inferredLeft)};
}

ConstantValueLogicalFunction::ConstantValueLogicalFunction(DataType dataType, std::string constantValueAsString)
    : constantValue(std::move(constantValueAsString)), dataType(std::move(dataType))
{
}

DataType ConstantValueLogicalFunction::getDataType() const
{
    return dataType;
};

ConstantValueLogicalFunction ConstantValueLogicalFunction::withDataType(const DataType& dataType) const
{
    auto copy = *this;
    copy.dataType = dataType;
    return copy;
};

std::vector<LogicalFunction> ConstantValueLogicalFunction::getChildren() const
{
    return {};
};

ConstantValueLogicalFunction ConstantValueLogicalFunction::withChildren(const std::vector<LogicalFunction>&) const
{
    return *this;
};

std::string_view ConstantValueLogicalFunction::getType() const
{
    return NAME;
}

bool ConstantValueLogicalFunction::operator==(const ConstantValueLogicalFunction& rhs) const
{
    return dataType == rhs.dataType && constantValue == rhs.constantValue;
}

std::string ConstantValueLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format("ConstantValueLogicalFunction({} : {})", constantValue, dataType);
    }
    return constantValue;
}

std::string ConstantValueLogicalFunction::getConstantValue() const
{
    return constantValue;
}

LogicalFunction ConstantValueLogicalFunction::withInferredDataType(TypeInferenceContext&) const
{
    if (dataType.type != DataType::Type::UNDEFINED)
    {
        return *this;
    }
    auto inferredDataType = inferConstantValueDataType(constantValue);
    if (inferredDataType.isType(DataType::Type::VARSIZED))
    {
        return ConstantValueLogicalFunction(std::move(inferredDataType), constantValue.substr(1, constantValue.size() - 2));
    }
    return ConstantValueLogicalFunction(std::move(inferredDataType), constantValue);
}

Reflected
Reflector<ConstantValueLogicalFunction>::operator()(const ConstantValueLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedConstantValueLogicalFunction{.value = function.getConstantValue(), .dataType = function.getDataType()});
}

ConstantValueLogicalFunction
Unreflector<ConstantValueLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [value, dataType] = context.unreflect<detail::ReflectedConstantValueLogicalFunction>(reflected);
    return ConstantValueLogicalFunction{dataType, std::move(value)};
}

/// NOLINTBEGIN(performance-unnecessary-value-param)
LogicalFunctionRegistryReturnType ConstantValueLogicalFunction::createConstantValue(LogicalFunctionRegistryArguments)
{
    PRECONDITION(false, "Function is only build directly via parser or via reflection, not using the registry");
    std::unreachable();
}

/// NOLINTEND(performance-unnecessary-value-param)

}
