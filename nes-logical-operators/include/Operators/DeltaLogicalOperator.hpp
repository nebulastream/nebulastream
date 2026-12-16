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
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Reorderer.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>

namespace NES
{

/// DELTA appends the difference between consecutive values for each requested field.
/// The first tuple has no predecessor and produces no output.
class DeltaLogicalOperator : public Reorderer, public ManagedByOperator
{
public:
    using DeltaExpression = std::pair<Identifier, LogicalFunction>;

    explicit DeltaLogicalOperator(WeakLogicalOperator self, std::vector<DeltaExpression> deltaExpressions);

    [[nodiscard]] const std::vector<DeltaExpression>& getDeltaExpressions() const;

    [[nodiscard]] bool operator==(const DeltaLogicalOperator& rhs) const;

    [[nodiscard]] DeltaLogicalOperator withTraitSet(TraitSet traitSet) const;
    [[nodiscard]] TraitSet getTraitSet() const;

    [[nodiscard]] DeltaLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const;
    [[nodiscard]] DeltaLogicalOperator withChildren(std::vector<LogicalOperator> children) const;
    [[nodiscard]] std::vector<LogicalOperator> getChildren() const;

    [[nodiscard]] LogicalOperator getChild() const;
    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const;
    [[nodiscard]] Schema<Field, Ordered> getOrderedOutputSchema(ChildOutputOrderProvider orderProvider) const override;

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId opId) const;
    [[nodiscard]] std::string_view getName() const noexcept;

    [[nodiscard]] DeltaLogicalOperator withInferredSchema() const;

private:
    /// Converts a numeric data type to its signed counterpart for the delta result.
    static DataType toSignedType(const DataType& inputType);
    void inferLocalSchema();

    static constexpr std::string_view NAME = "Delta";
    std::vector<DeltaExpression> deltaExpressions;

    std::optional<LogicalOperator> child;
    TraitSet traitSet;
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;
};

template <>
struct Reflector<TypedLogicalOperator<DeltaLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<DeltaLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<DeltaLogicalOperator>>
{
    TypedLogicalOperator<DeltaLogicalOperator> operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalOperatorConcept<DeltaLogicalOperator>);

}

namespace NES::detail
{
struct ReflectedDeltaLogicalOperator
{
    LogicalOperator child;
    std::vector<DeltaLogicalOperator::DeltaExpression> deltaExpressions;
};
}

template <>
struct std::hash<NES::DeltaLogicalOperator>
{
    std::size_t operator()(const NES::DeltaLogicalOperator& op) const noexcept;
};
