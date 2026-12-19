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
#include <memory>
#include <optional>
#include <vector>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Join/HashJoin/HJProbePhysicalOperatorBase.hpp>
#include <Join/StreamJoinUtil.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Operators/Windows/WindowMetaData.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Time/Timestamp.hpp>
#include <ExecutionContext.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES
{

/// Performs the hash join probe for outer joins (left, right, full).
/// Handles MATCH_PAIRS tasks (via base class) and NULL_FILL tasks
/// (emitting unmatched tuples with NULL-filled fields for the missing side).
class HJOuterProbePhysicalOperator final : public HJProbePhysicalOperatorBase
{
public:
    HJOuterProbePhysicalOperator(
        OperatorHandlerId operatorHandlerId,
        PhysicalFunction joinFunction,
        WindowMetaData windowMetaData,
        JoinSchema joinSchema,
        std::shared_ptr<PagedVectorTupleLayout> leftTupleLayout,
        std::shared_ptr<PagedVectorTupleLayout> rightTupleLayout,
        ChainedHashMapConfig leftHashMapBasedOptions,
        ChainedHashMapConfig rightHashMapBasedOptions,
        std::optional<PhysicalFunction> residual);

    static constexpr bool supportsJoinType(JoinLogicalOperator::JoinType joinType) noexcept
    {
        return joinType == JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN || joinType == JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN
            || joinType == JoinLogicalOperator::JoinType::OUTER_FULL_JOIN;
    }

protected:
    void probeWindow(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const override;

private:
    /// The two structs hold the inputs of one null-fill task. "Outer" is the preserved side, "inner" the side whose fields are NULL-filled.
    /// Both only live for the duration of the performNullFillProbe call, hence the reference members.
    /// NOLINTBEGIN(cppcoreguidelines-avoid-const-or-ref-data-members)

    /// Known while tracing: depends only on the query and on which side is preserved
    struct NullFillConfig
    {
        const ChainedHashMapConfig& outerHashMapConfig;
        const ChainedHashMapConfig& innerHashMapConfig;
        const std::shared_ptr<PagedVectorTupleLayout>& outerTupleLayout;
        const std::shared_ptr<PagedVectorTupleLayout>& innerTupleLayout;
        std::vector<Record::RecordFieldIdentifier> outerFields;
        std::vector<Record::RecordFieldIdentifier> innerFields;
        const Schema<QualifiedUnboundField, Ordered>& nullSideSchema;
    };

    /// Known only when the compiled pipeline runs
    struct NullFillValues
    {
        const BorrowedNautilusBuffer& recordBufferRef;
        /// Absolute child-buffer indices (on the record buffer) at which the hash map buffers of a side start; left ones are stored first
        nautilus::val<uint64_t> outerOffset;
        nautilus::val<uint64_t> outerNumberOfHashMaps;
        nautilus::val<uint64_t> innerOffset;
        nautilus::val<uint64_t> innerNumberOfHashMaps;
        const nautilus::val<Timestamp>& windowStart;
        const nautilus::val<Timestamp>& windowEnd;
    };

    /// NOLINTEND(cppcoreguidelines-avoid-const-or-ref-data-members)

    /// Emits every outer tuple that has no partner with an equal key for which the residual holds, NULL-filled on the inner side.
    void performNullFillProbe(ExecutionContext& executionCtx, const NullFillConfig& staticInfo, const NullFillValues& runtimeInfo) const;

    /// Null-fill for the outer tuples of one hash map entry without a residual: the key alone decides for the whole entry.
    void nullFillEntry(
        ExecutionContext& executionCtx,
        const NullFillConfig& staticInfo,
        const NullFillValues& runtimeInfo,
        const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
        const PagedVectorRef& outerPagedVector) const;

    /// Whether an inner tuple with the key of outerEntryRef satisfies the residual together with outerRecord.
    [[nodiscard]] nautilus::val<bool> hasResidualPartner(
        ExecutionContext& executionCtx,
        const NullFillConfig& staticInfo,
        const NullFillValues& runtimeInfo,
        const PhysicalFunction& activeResidual,
        const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
        const Record& outerRecord) const;

    /// Null-fill for the outer tuples of one hash map entry with a residual: an outer tuple is matched only if an inner tuple with the
    /// same key also satisfies the residual, so the decision is per tuple instead of per key.
    void nullFillEntryWithResidual(
        ExecutionContext& executionCtx,
        const NullFillConfig& staticInfo,
        const NullFillValues& runtimeInfo,
        const PhysicalFunction& activeResidual,
        const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
        const PagedVectorRef& outerPagedVector) const;
};

}
