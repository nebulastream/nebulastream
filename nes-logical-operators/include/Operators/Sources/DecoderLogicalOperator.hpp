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

#include <Codecs/DecoderDescriptor.hpp>
#include <DataTypes/UnboundField.hpp>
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

namespace NES
{

/// Decodes the bytes of a source, such as decompressing them, before the input formatter parses them into tuples.
/// A query applies it to a source, and after source expansion its child is a physical source or the decoder before it in decoding order.
/// Example: `ZSTD(LZ4(stream))` becomes `Decoder(ZSTD) <- Decoder(LZ4) <- Source`, which decompresses LZ4 frames first.
/// The output schema is the source's: the bytes still encode the source's tuples.
/// The source thread runs the decoder, so it is placed and pipelined with its source.
class DecoderLogicalOperator final : public ManagedByOperator
{
public:
    explicit DecoderLogicalOperator(WeakLogicalOperator self, DecoderDescriptor descriptor);
    DecoderLogicalOperator(WeakLogicalOperator self, DecoderDescriptor descriptor, LogicalOperator child);

    static TypedLogicalOperator<DecoderLogicalOperator> create(DecoderDescriptor descriptor, LogicalOperator child);

    [[nodiscard]] const DecoderDescriptor& getDecoderDescriptor() const;

    [[nodiscard]] bool operator==(const DecoderLogicalOperator& rhs) const;

    [[nodiscard]] DecoderLogicalOperator withTraitSet(TraitSet traitSet) const;
    [[nodiscard]] TraitSet getTraitSet() const;

    [[nodiscard]] DecoderLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const;
    [[nodiscard]] DecoderLogicalOperator withChildren(std::vector<LogicalOperator> children) const;
    [[nodiscard]] std::vector<LogicalOperator> getChildren() const;
    [[nodiscard]] LogicalOperator getChild() const;

    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const;

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId) const;
    [[nodiscard]] std::string_view getName() const noexcept;

    [[nodiscard]] DecoderLogicalOperator withInferredSchema() const;

private:
    static constexpr std::string_view NAME = "Decoder";

    DecoderDescriptor descriptor;
    std::optional<LogicalOperator> child;

    void inferLocalSchema();
    /// Set during schema inference
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;

    TraitSet traitSet;

    friend struct std::hash<DecoderLogicalOperator>;
};

/// The source whose bytes the operator outputs, before any input formatter: the operator itself if it is a source,
/// or the source below a chain of decoders. Empty for every other operator, whose output is tuples.
[[nodiscard]] std::optional<TypedLogicalOperator<SourceDescriptorLogicalOperator>> findUnformattedSource(const LogicalOperator& op);

namespace detail
{
struct ReflectedDecoderLogicalOperator
{
    OperatorId operatorId{OperatorId::INVALID};
    DecoderDescriptor decoder;
};
}

template <>
struct Reflector<TypedLogicalOperator<DecoderLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<DecoderLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<DecoderLogicalOperator>>
{
    using ContextType = std::shared_ptr<ReflectedPlan>;
    ContextType plan;
    explicit Unreflector(ContextType plan);
    TypedLogicalOperator<DecoderLogicalOperator> operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

static_assert(LogicalOperatorConcept<DecoderLogicalOperator>);

}

template <>
struct std::hash<NES::DecoderLogicalOperator>
{
    uint64_t operator()(const NES::DecoderLogicalOperator& op) const noexcept;
};
