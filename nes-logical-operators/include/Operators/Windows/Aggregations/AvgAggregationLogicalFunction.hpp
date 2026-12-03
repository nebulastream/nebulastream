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
#include <string>
#include <string_view>
#include <DataTypes/DataType.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <SerializableVariantDescriptor.pb.h>

namespace NES
{

class AvgAggregationLogicalFunction final
{
public:
    explicit AvgAggregationLogicalFunction(AggregationFieldAccess inputFunction);

    [[nodiscard]] AggregationFieldAccess getInputFunction() const;
    [[nodiscard]] AvgAggregationLogicalFunction withInferredType(const Schema<Field, Unordered>& schema) const;
    [[nodiscard]] static std::string_view getName() noexcept;
    [[nodiscard]] DataType getAggregateType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;
    [[nodiscard]] bool operator==(const AvgAggregationLogicalFunction& other) const;
    [[nodiscard]] static bool shallIncludeNullValues() noexcept;

    static AggregationLogicalFunctionRegistryReturnType create(AggregationLogicalFunctionRegistryArguments arguments);
    [[nodiscard]] static std::expected<NESType, Exception> inferAggregateType(const NESType& input);
    [[nodiscard]] static NESTypeConstructor typeConstructor()
    {
        return aggregationLogicalFunctionTypeConstructor<
            &AvgAggregationLogicalFunction::create,
            &AvgAggregationLogicalFunction::inferAggregateType>(NAME);
    }

private:
    AggregationFieldAccess inputFunction;
    bool nullable{};
    static constexpr std::string_view NAME = "Avg";
    static constexpr DataType::Type finalAggregateStampType = DataType::Type::FLOAT64;
};

template <>
struct Reflector<AvgAggregationLogicalFunction>
{
    Reflected operator()(const AvgAggregationLogicalFunction& function, const ReflectionContext& context) const;
};

template <>
struct Unreflector<AvgAggregationLogicalFunction>
{
    AvgAggregationLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

}

template <>
struct std::hash<NES::AvgAggregationLogicalFunction>
{
    size_t operator()(const NES::AvgAggregationLogicalFunction& aggregationFunction) const noexcept;
};

static_assert(NES::WindowAggregationFunctionConcept<NES::AvgAggregationLogicalFunction>);
