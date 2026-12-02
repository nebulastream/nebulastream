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

/// BITS(value, offset, width): the bit field of `width` bits starting at bit `offset` of an integer value, as UINT64.
/// A general bit-field extraction for values that pack several fields (e.g. IMAGE_LARGEST_BLOB). The value is taken as
/// its 64-bit two's complement; an offset >= 64 or a width <= 0 gives 0, and a width >= 64 takes all remaining bits.
/// The result is null if any argument is null.
class BitsLogicalFunction final
{
public:
    static constexpr std::string_view NAME = "BITS";
    static constexpr size_t ARITY = 3;

    explicit BitsLogicalFunction(std::vector<LogicalFunction> children);

    [[nodiscard]] bool operator==(const BitsLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] BitsLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    /// NOLINTNEXTLINE(readability-identifier-naming)
    static LogicalFunctionRegistryReturnType createBITS(LogicalFunctionRegistryArguments arguments);

private:
    DataType dataType;
    std::vector<LogicalFunction> children;
};

namespace detail
{
struct ReflectedBitsLogicalFunction
{
    std::vector<LogicalFunction> children;
};
}

template <>
struct Unreflector<BitsLogicalFunction>
{
    BitsLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

template <>
struct Reflector<BitsLogicalFunction>
{
    Reflected operator()(const BitsLogicalFunction& function, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<BitsLogicalFunction>);

}

FMT_OSTREAM(NES::BitsLogicalFunction);
