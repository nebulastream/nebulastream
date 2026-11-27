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

/// Serves as the default constructor for values of registered data type plugins.
/// Expects to receive one value per subfield in the order of the subfield vector.
/// Does not cast implicitly: Every argument value must be of its subfield's data type.
/// The function will check this during type inference and throw if the check fails.
class ConstructTypeLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "ConstructType";

    ConstructTypeLogicalFunction(DataType valueType, std::vector<LogicalFunction> children);

    [[nodiscard]] bool operator==(const ConstructTypeLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] ConstructTypeLogicalFunction withDataType(const DataType& dataType) const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] ConstructTypeLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    static LogicalFunctionRegistryReturnType createConstructType(LogicalFunctionRegistryArguments arguments);

private:
    DataType valueType;
    std::vector<LogicalFunction> children;
};

namespace detail
{

struct ReflectedConstructTypeLogicalFunction
{
    DataType valueType;
    std::vector<LogicalFunction> children;
};

}

template <>
struct Reflector<ConstructTypeLogicalFunction>
{
    Reflected operator()(const ConstructTypeLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<ConstructTypeLogicalFunction>
{
    ConstructTypeLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<ConstructTypeLogicalFunction>);

}

FMT_OSTREAM(NES::ConstructTypeLogicalFunction);
