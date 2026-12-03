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

class NegateLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "Negate";

    explicit NegateLogicalFunction(LogicalFunction child);

    [[nodiscard]] bool operator==(const NegateLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] NegateLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    static LogicalFunctionRegistryReturnType createNegate(LogicalFunctionRegistryArguments arguments);
    [[nodiscard]] static std::expected<NESType, Exception> inferResultType(const NESType& input);
    [[nodiscard]] static NESTypeConstructor typeConstructor()
    {
        return logicalFunctionTypeConstructor<&NegateLogicalFunction::createNegate, &NegateLogicalFunction::inferResultType>(NAME);
    }

private:
    DataType dataType;
    LogicalFunction child;

    friend Reflector<NegateLogicalFunction>;
};

template <>
struct Reflector<NegateLogicalFunction>
{
    Reflected operator()(const NegateLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<NegateLogicalFunction>
{
    NegateLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<NegateLogicalFunction>);

}

namespace NES::detail
{
struct ReflectedNegateLogicalFunction
{
    LogicalFunction child;
};
}

FMT_OSTREAM(NES::NegateLogicalFunction);
