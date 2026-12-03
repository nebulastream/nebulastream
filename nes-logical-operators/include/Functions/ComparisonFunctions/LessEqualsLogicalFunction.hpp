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

class LessEqualsLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "LessEquals";

    LessEqualsLogicalFunction(LogicalFunction left, LogicalFunction right);

    [[nodiscard]] bool operator==(const LessEqualsLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] LessEqualsLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    static LogicalFunctionRegistryReturnType createLessEquals(LogicalFunctionRegistryArguments arguments);
    [[nodiscard]] static std::expected<NESType, Exception> inferResultType(const NESType& left, const NESType& right);
    [[nodiscard]] static NESTypeConstructor typeConstructor()
    {
        return logicalFunctionTypeConstructor<&LessEqualsLogicalFunction::createLessEquals, &LessEqualsLogicalFunction::inferResultType>(NAME);
    }

private:
    LogicalFunction left, right;
    DataType dataType;

    friend Reflector<LessEqualsLogicalFunction>;
};

template <>
struct Reflector<LessEqualsLogicalFunction>
{
    Reflected operator()(const LessEqualsLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<LessEqualsLogicalFunction>
{
    LessEqualsLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<LessEqualsLogicalFunction>);

}

namespace NES::detail
{
struct ReflectedLessEqualsLogicalFunction
{
    LogicalFunction left;
    LogicalFunction right;
};
}

FMT_OSTREAM(NES::LessEqualsLogicalFunction);
