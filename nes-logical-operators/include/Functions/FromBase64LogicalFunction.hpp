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

/// Logical function that decodes a VARSIZED base64 string into raw VARSIZED bytes.
class FromBase64LogicalFunction final
{
public:
    static constexpr std::string_view NAME = "FROM_BASE64";

    /// NOLINTNEXTLINE(modernize-pass-by-value)
    explicit FromBase64LogicalFunction(const LogicalFunction& child);

    [[nodiscard]] bool operator==(const FromBase64LogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] FromBase64LogicalFunction withDataType(const DataType& dataType) const;
    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] FromBase64LogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    /// NOLINTNEXTLINE(readability-identifier-naming)
    static LogicalFunctionRegistryReturnType createFROM_BASE64(LogicalFunctionRegistryArguments arguments);
    [[nodiscard]] static std::expected<NESType, Exception> inferResultType(const NESType& input);
    [[nodiscard]] static NESTypeConstructor typeConstructor()
    {
        return logicalFunctionTypeConstructor<&FromBase64LogicalFunction::createFROM_BASE64, &FromBase64LogicalFunction::inferResultType>(NAME);
    }

private:
    DataType dataType;
    LogicalFunction child;

    friend Reflector<FromBase64LogicalFunction>;
};

template <>
struct Reflector<FromBase64LogicalFunction>
{
    Reflected operator()(const FromBase64LogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<FromBase64LogicalFunction>
{
    FromBase64LogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<FromBase64LogicalFunction>);
}

namespace NES::detail
{
struct ReflectedFromBase64LogicalFunction
{
    std::optional<LogicalFunction> child;
};
}

FMT_OSTREAM(NES::FromBase64LogicalFunction);
