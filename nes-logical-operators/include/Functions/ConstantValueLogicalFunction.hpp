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

#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

/// A constant value stored as literal text alongside an explicit or `UNDEFINED` data type.
/// `withInferredDataType` infers the type from the literal text when it is `UNDEFINED` (stripping surrounding single quotes for strings),
/// and keeps any explicit type unchanged.
class ConstantValueLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "ConstantValue";

    ConstantValueLogicalFunction(DataType dataType, std::string constantValueAsString);

    [[nodiscard]] std::string getConstantValue() const;

    [[nodiscard]] bool operator==(const ConstantValueLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] ConstantValueLogicalFunction withDataType(const DataType& dataType) const;
    [[nodiscard]] LogicalFunction withInferredDataType(TypeInferenceContext& context) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] ConstantValueLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    static LogicalFunctionRegistryReturnType createConstantValue(LogicalFunctionRegistryArguments arguments);

private:
    const std::string constantValue;
    DataType dataType;
};

/// Infers the types of the two operands of an arithmetic function.
/// A literal without a type becomes a UINT64 if the other operand is a UINT64 and the literal is not negative.
/// Otherwise, `id + 1` would be an INT64, because literals are signed.
std::pair<LogicalFunction, LogicalFunction>
inferArithmeticOperands(const LogicalFunction& left, const LogicalFunction& right, TypeInferenceContext& context);

template <>
struct Reflector<ConstantValueLogicalFunction>
{
    Reflected operator()(const ConstantValueLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<ConstantValueLogicalFunction>
{
    ConstantValueLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<ConstantValueLogicalFunction>);
}

namespace NES::detail
{
struct ReflectedConstantValueLogicalFunction
{
    std::string value;
    DataType dataType;
};
}

FMT_OSTREAM(NES::ConstantValueLogicalFunction);
