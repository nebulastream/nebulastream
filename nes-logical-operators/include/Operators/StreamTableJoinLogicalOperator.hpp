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

#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/OriginIdAssigner.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/ReflectedOperator.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>

namespace NES
{

/// NOLINTNEXTLINE(misc-multiple-inheritance)
class StreamTableJoinLogicalOperator final : public OriginIdAssigner, public ManagedByOperator
{
public:
    explicit StreamTableJoinLogicalOperator(WeakLogicalOperator self, LogicalFunction joinFunction);

    explicit StreamTableJoinLogicalOperator(
        WeakLogicalOperator self, std::array<LogicalOperator, 2> children, LogicalFunction joinFunction);

    static TypedLogicalOperator<StreamTableJoinLogicalOperator> create(LogicalFunction joinFunction);

    static TypedLogicalOperator<StreamTableJoinLogicalOperator>
    create(std::array<LogicalOperator, 2> children, LogicalFunction joinFunction);

    [[nodiscard]] LogicalFunction getJoinFunction() const;
    [[nodiscard]] LogicalOperator getStreamChild() const;
    [[nodiscard]] LogicalOperator getTableChild() const;
    [[nodiscard]] std::optional<SourceDescriptor> getRefreshableTableSource() const;

    [[nodiscard]] bool operator==(const StreamTableJoinLogicalOperator& rhs) const;
    [[nodiscard]] StreamTableJoinLogicalOperator withTraitSet(TraitSet traitSet) const;
    [[nodiscard]] TraitSet getTraitSet() const;
    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const;
    [[nodiscard]] StreamTableJoinLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const;
    [[nodiscard]] StreamTableJoinLogicalOperator withChildren(std::vector<LogicalOperator> children) const;
    [[nodiscard]] std::vector<LogicalOperator> getChildren() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId id) const;
    [[nodiscard]] static std::string_view getName() noexcept;
    [[nodiscard]] StreamTableJoinLogicalOperator withInferredSchema() const;

private:
    static constexpr std::string_view NAME = "StreamTableJoin";

    enum class TableInputRole : uint8_t
    {
        Streaming,
        RefreshableFile,
        UnsupportedRefreshable
    };

    static TableInputRole resolveTableInputRole(const LogicalOperator& op, bool direct);
    void setChildren(std::array<LogicalOperator, 2> newChildren);
    void inferLocalSchema();

    std::optional<std::array<LogicalOperator, 2>> children;
    TableInputRole tableInputRole = TableInputRole::Streaming;
    LogicalFunction joinFunction;
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> outputSchema;
    TraitSet traitSet;

    friend struct std::hash<StreamTableJoinLogicalOperator>;
    friend struct Reflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>;
};

static_assert(LogicalOperatorConcept<StreamTableJoinLogicalOperator>);

[[nodiscard]] std::vector<LogicalOperator> streamingInputs(const LogicalOperator& op);

template <>
struct Reflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<StreamTableJoinLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<StreamTableJoinLogicalOperator>>
{
    using ContextType = std::shared_ptr<ReflectedPlan>;
    explicit Unreflector(ContextType operatorMapping);
    TypedLogicalOperator<StreamTableJoinLogicalOperator> operator()(const Reflected& reflected, const ReflectionContext& context) const;

private:
    ContextType plan;
};

namespace detail
{
struct ReflectedStreamTableJoinLogicalOperator
{
    OperatorId operatorId{OperatorId::INVALID};
    LogicalFunction joinFunction;
};
}

}

template <>
struct std::hash<NES::StreamTableJoinLogicalOperator>
{
    std::size_t operator()(const NES::StreamTableJoinLogicalOperator& op) const noexcept;
};
