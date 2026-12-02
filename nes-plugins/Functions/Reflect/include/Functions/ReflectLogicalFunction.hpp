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

#include <cstddef>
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
#include <Util/ReflectionFwd.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

/// REFLECT(value, lo, hi): folds a value into [lo, hi] by mirroring it at the bounds, as FLOAT64:
/// lo + tri((value - lo) mod 2(hi - lo)), where tri(m) = m for m <= hi - lo and 2(hi - lo) - m otherwise. This is how
/// a ball's straight-line path unfolds into its path between two walls. If hi <= lo, the result is lo.
/// The result is null if any argument is null.
class ReflectLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "REFLECT";
    static constexpr size_t ARITY = 3;

    explicit ReflectLogicalFunction(std::vector<LogicalFunction> children);

    [[nodiscard]] bool operator==(const ReflectLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] ReflectLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    /// NOLINTNEXTLINE(readability-identifier-naming)
    static LogicalFunctionRegistryReturnType createREFLECT(LogicalFunctionRegistryArguments arguments);

private:
    DataType dataType;
    std::vector<LogicalFunction> children;
};

namespace detail
{
struct ReflectedReflectLogicalFunction
{
    std::vector<LogicalFunction> children;
};
}

template <>
struct Unreflector<ReflectLogicalFunction>
{
    ReflectLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

template <>
struct Reflector<ReflectLogicalFunction>
{
    Reflected operator()(const ReflectLogicalFunction& function, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<ReflectLogicalFunction>);

}

FMT_OSTREAM(NES::ReflectLogicalFunction);
