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

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/ReflectedOperator.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{

/// Parses the bytes of a source into tuples: `InputFormatter(CSV) <- Source`. NATIVE sources have none.
class InputFormatterLogicalOperator final : public ManagedByOperator
{
public:
    InputFormatterLogicalOperator(
        WeakLogicalOperator self,
        InputFormatterDescriptor descriptor,
        std::optional<std::vector<Identifier>> projectedFields,
        LogicalOperator child);

    static TypedLogicalOperator<InputFormatterLogicalOperator> create(
        InputFormatterDescriptor descriptor, LogicalOperator child, std::optional<std::vector<Identifier>> projectedFields = std::nullopt);

    [[nodiscard]] const InputFormatterDescriptor& getDescriptor() const;

    /// Empty if the formatter emits every field of the source.
    [[nodiscard]] const std::optional<std::vector<Identifier>>& getProjectedFields() const;
    [[nodiscard]] InputFormatterLogicalOperator withProjectedFields(std::vector<Identifier> projectedFields) const;

    [[nodiscard]] bool operator==(const InputFormatterLogicalOperator& rhs) const;

    [[nodiscard]] InputFormatterLogicalOperator withTraitSet(TraitSet traitSet) const;
    [[nodiscard]] TraitSet getTraitSet() const;

    [[nodiscard]] InputFormatterLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const;
    [[nodiscard]] InputFormatterLogicalOperator withChildren(std::vector<LogicalOperator> children) const;
    [[nodiscard]] std::vector<LogicalOperator> getChildren() const;
    [[nodiscard]] LogicalOperator getChild() const;

    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const;

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId) const;
    [[nodiscard]] std::string_view getName() const noexcept;

    [[nodiscard]] InputFormatterLogicalOperator withInferredSchema() const;

private:
    static constexpr std::string_view NAME = "InputFormatter";

    InputFormatterDescriptor descriptor;
    std::optional<std::vector<Identifier>> projectedFields;
    std::optional<LogicalOperator> child;

    void inferLocalSchema();
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;

    TraitSet traitSet;

    friend struct std::hash<InputFormatterLogicalOperator>;
};

/// The source itself, or the source below an input formatter.
[[nodiscard]] std::optional<TypedLogicalOperator<SourceDescriptorLogicalOperator>> findOwningSource(const LogicalOperator& op);

namespace detail
{
struct ReflectedInputFormatterLogicalOperator
{
    OperatorId operatorId{OperatorId::INVALID};
    InputFormatterDescriptor descriptor;
    std::optional<std::vector<Identifier>> projectedFields;
};
}

template <>
struct Reflector<TypedLogicalOperator<InputFormatterLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<InputFormatterLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<InputFormatterLogicalOperator>>
{
    using ContextType = std::shared_ptr<ReflectedPlan>;
    ContextType plan;
    explicit Unreflector(ContextType plan);
    TypedLogicalOperator<InputFormatterLogicalOperator> operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalOperatorConcept<InputFormatterLogicalOperator>);

}

template <>
struct std::hash<NES::InputFormatterLogicalOperator>
{
    uint64_t operator()(const NES::InputFormatterLogicalOperator& op) const noexcept;
};
