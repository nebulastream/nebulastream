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
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

/// A call of an aggregate UDF (CREATE AGGREGATE FUNCTION) in a windowed aggregation: `udfName(field0, field1, ...)`. The SQL
/// parser creates it with the name and the fields only; UDFResolutionRule attaches the catalog descriptor, which then travels
/// with the plan. NES keeps the argument rows of each group and window, and the UDF's `lower` turns them into the result.
class UdfAggregationLogicalFunction
{
public:
    UdfAggregationLogicalFunction(std::string udfName, std::vector<AggregationFieldAccess> arguments);
    UdfAggregationLogicalFunction(std::string udfName, std::optional<UdfDescriptor> descriptor, std::vector<AggregationFieldAccess> arguments);

    [[nodiscard]] UdfAggregationLogicalFunction withInferredType(const Schema<Field, Unordered>& schema) const;
    [[nodiscard]] static std::string_view getName() noexcept;
    [[nodiscard]] DataType getAggregateType() const;
    /// Rows with a NULL argument are not kept, as SQL aggregates skip NULL inputs.
    [[nodiscard]] static bool shallIncludeNullValues() noexcept;
    [[nodiscard]] AggregationFieldAccess getInputFunction() const;
    [[nodiscard]] std::vector<AggregationFieldAccess> getInputFunctions() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;
    [[nodiscard]] bool operator==(const UdfAggregationLogicalFunction& other) const;

    [[nodiscard]] const std::string& getUdfName() const { return udfName; }

    [[nodiscard]] const std::optional<UdfDescriptor>& getDescriptor() const { return descriptor; }

    [[nodiscard]] UdfAggregationLogicalFunction withDescriptor(UdfDescriptor descriptor) const;

    static constexpr std::string_view NAME = "Udf";

private:
    std::string udfName;
    std::optional<UdfDescriptor> descriptor;
    std::vector<AggregationFieldAccess> arguments;
};

namespace detail
{
struct ReflectedUdfAggregationLogicalFunction
{
    std::string udfName;
    std::optional<UdfDescriptor> descriptor;
    std::vector<AggregationFieldAccess> arguments;
};
}

template <>
struct Reflector<UdfAggregationLogicalFunction>
{
    Reflected operator()(const UdfAggregationLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<UdfAggregationLogicalFunction>
{
    UdfAggregationLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};
}

template <>
struct std::hash<NES::UdfAggregationLogicalFunction>
{
    size_t operator()(const NES::UdfAggregationLogicalFunction& aggregationFunction) const noexcept;
};

static_assert(NES::WindowAggregationFunctionConcept<NES::UdfAggregationLogicalFunction>);
