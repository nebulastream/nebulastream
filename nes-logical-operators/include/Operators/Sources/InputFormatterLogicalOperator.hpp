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

/// Parses the bytes of a source into tuples of the source's schema.
/// Its child is the source, or the source's last decoder: `InputFormatter(CSV) <- Decoder(ZSTD) <- Source`.
/// A source in the NATIVE format has no input formatter, because its buffers hold tuples already.
/// Projection pushdown limits the parsed fields to those that the operators above read, so the formatter parses nothing else.
class InputFormatterLogicalOperator final : public ManagedByOperator
{
public:
    InputFormatterLogicalOperator(
        WeakLogicalOperator self,
        InputFormatterDescriptor descriptor,
        std::optional<std::vector<Identifier>> parsedFields,
        LogicalOperator child);

    static TypedLogicalOperator<InputFormatterLogicalOperator> create(InputFormatterDescriptor descriptor, LogicalOperator child);

    [[nodiscard]] const InputFormatterDescriptor& getDescriptor() const;

    /// Empty if the formatter parses every field of the source.
    [[nodiscard]] const std::optional<std::vector<Identifier>>& getParsedFields() const;
    [[nodiscard]] InputFormatterLogicalOperator withParsedFields(std::vector<Identifier> parsedFields) const;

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
    std::optional<std::vector<Identifier>> parsedFields;
    std::optional<LogicalOperator> child;

    void inferLocalSchema();
    /// Set during schema inference
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;

    TraitSet traitSet;

    friend struct std::hash<InputFormatterLogicalOperator>;
};

/// The source that the operator belongs to: the operator itself if it is a source,
/// or the source below a chain of the source's decoders and its input formatter.
/// These operators are placed on the source's host and take no operator capacity there.
[[nodiscard]] std::optional<TypedLogicalOperator<SourceDescriptorLogicalOperator>> findOwningSource(const LogicalOperator& op);

namespace detail
{
struct ReflectedInputFormatterLogicalOperator
{
    OperatorId operatorId{OperatorId::INVALID};
    InputFormatterDescriptor descriptor;
    std::optional<std::vector<Identifier>> parsedFields;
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
