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
#include <Join/HashJoin/HJOuterProbePhysicalOperator.hpp>

#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>
#include <DataTypes/DataTypesUtil.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Join/HashJoin/HJOperatorHandler.hpp>
#include <Join/HashJoin/HJProbePhysicalOperatorBase.hpp>
#include <Join/StreamJoinProbePhysicalOperator.hpp>
#include <Join/StreamJoinUtil.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Operators/Windows/WindowMetaData.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <SliceStore/WindowSlicesStoreInterface.hpp>
#include <Time/Timestamp.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_enum.hpp>
#include <val_ptr.hpp>

namespace NES
{

namespace
{
/// Loads the PagedVector child buffer referenced by a chained hash map entry's value area (which stores a child-buffer index
/// into the hash map's own buffer).
PagedVectorRef
loadEntryPagedVector(const ChainedHashMapRef::ChainedEntryRef& entryRef, const std::shared_ptr<PagedVectorTupleLayout>& tupleLayout)
{
    /// The entry's value area stores the child-buffer index of its paged vector; getChild loads that child as an owned buffer.
    auto pagedVectorBuffer
        = entryRef.hashMapBuffer.getChildFromIndexAddress(static_cast<nautilus::val<uint32_t*>>(entryRef.getValueMemArea()));
    /// Must move the owned buffer into the PagedVectorRef rather than wrap a BorrowedNautilusBuffer around it: a
    /// borrowed view only stores a pointer back to `pagedVectorBuffer`, which would dangle once this function returns.
    return PagedVectorRef{std::move(pagedVectorBuffer), tupleLayout};
}
}

HJOuterProbePhysicalOperator::HJOuterProbePhysicalOperator(
    const OperatorHandlerId operatorHandlerId,
    PhysicalFunction joinFunction,
    WindowMetaData windowMetaData,
    JoinSchema joinSchema,
    std::shared_ptr<PagedVectorTupleLayout> leftTupleLayout,
    std::shared_ptr<PagedVectorTupleLayout> rightTupleLayout,
    ChainedHashMapConfig leftHashMapBasedOptions,
    ChainedHashMapConfig rightHashMapBasedOptions,
    std::optional<PhysicalFunction> residual)
    : HJProbePhysicalOperatorBase(
          operatorHandlerId,
          std::move(joinFunction),
          std::move(windowMetaData),
          std::move(joinSchema),
          std::move(leftTupleLayout),
          std::move(rightTupleLayout),
          std::move(leftHashMapBasedOptions),
          std::move(rightHashMapBasedOptions),
          std::move(residual))
{
}

void HJOuterProbePhysicalOperator::performNullFillProbe(
    ExecutionContext& executionCtx, const NullFillConfig& staticInfo, const NullFillValues& runtimeInfo) const
{
    /// Iterate all outer (preserved-side) hash maps
    for (nautilus::val<uint64_t> outerIdx = 0; outerIdx < runtimeInfo.outerNumberOfHashMaps; ++outerIdx)
    {
        auto outerHashMapBuffer = runtimeInfo.recordBufferRef.getChild(runtimeInfo.outerOffset + outerIdx);
        const ChainedHashMapRef outerHashMap{outerHashMapBuffer, staticInfo.outerHashMapConfig};

        for (const auto outerEntry : outerHashMap)
        {
            const ChainedHashMapRef::ChainedEntryRef outerEntryRef{
                outerEntry, outerHashMapBuffer, staticInfo.outerHashMapConfig.fieldKeys, staticInfo.outerHashMapConfig.fieldValues};
            const PagedVectorRef outerPagedVector = loadEntryPagedVector(outerEntryRef, staticInfo.outerTupleLayout);

            if (residual.has_value())
            {
                nullFillEntryWithResidual(executionCtx, staticInfo, runtimeInfo, *residual, outerEntryRef, outerPagedVector);
            }
            else
            {
                nullFillEntry(executionCtx, staticInfo, runtimeInfo, outerEntryRef, outerPagedVector);
            }
        }
    }
}

void HJOuterProbePhysicalOperator::nullFillEntry(
    ExecutionContext& executionCtx,
    const NullFillConfig& staticInfo,
    const NullFillValues& runtimeInfo,
    const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
    const PagedVectorRef& outerPagedVector) const
{
    nautilus::val<bool> matched{false};
    for (nautilus::val<uint64_t> innerIdx = 0; innerIdx < runtimeInfo.innerNumberOfHashMaps; ++innerIdx)
    {
        auto innerHashMapBuffer = runtimeInfo.recordBufferRef.getChild(runtimeInfo.innerOffset + innerIdx);
        ChainedHashMapRef innerHashMap{innerHashMapBuffer, staticInfo.innerHashMapConfig};

        matched = matched or (findPartner(innerHashMap, outerEntryRef, staticInfo.outerHashMapConfig) != nullptr);
    }
    if (!matched)
    {
        /// Emit unmatched outer tuples with NULL-filled inner fields
        for (auto outerIt = outerPagedVector.begin(); outerIt != outerPagedVector.end(); ++outerIt)
        {
            const auto outerRecord = *outerIt;
            auto nullRecord = createNullFilledJoinedRecord(
                outerRecord, runtimeInfo.windowStart, runtimeInfo.windowEnd, staticInfo.outerFields, staticInfo.nullSideSchema);
            executeChild(executionCtx, nullRecord);
        }
    }
}

nautilus::val<bool> HJOuterProbePhysicalOperator::hasResidualPartner(
    ExecutionContext& executionCtx,
    const NullFillConfig& staticInfo,
    const NullFillValues& runtimeInfo,
    const PhysicalFunction& activeResidual,
    const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
    const Record& outerRecord) const
{
    /// Stops at the first partner for which the residual holds. The early exit is part of the loop conditions instead of a
    /// `break`: the loop body owns a child buffer, whose destructor is a traced call. A `break` shares that cleanup with the
    /// fall-through path, so nautilus sees the same trace tag on both paths, merges them, and the fall-through path then
    /// leaves the loop after the first inner hash map.
    nautilus::val<bool> matched{false};
    for (nautilus::val<uint64_t> innerIdx = 0; innerIdx < runtimeInfo.innerNumberOfHashMaps and not matched; ++innerIdx)
    {
        auto innerHashMapBuffer = runtimeInfo.recordBufferRef.getChild(runtimeInfo.innerOffset + innerIdx);
        ChainedHashMapRef innerHashMap{innerHashMapBuffer, staticInfo.innerHashMapConfig};
        if (const auto innerEntry = findPartner(innerHashMap, outerEntryRef, staticInfo.outerHashMapConfig); innerEntry != nullptr)
        {
            const ChainedHashMapRef::ChainedEntryRef innerEntryRef{
                static_cast<nautilus::val<ChainedHashMapEntry*>>(innerEntry),
                innerHashMapBuffer,
                staticInfo.innerHashMapConfig.fieldKeys,
                staticInfo.innerHashMapConfig.fieldValues};
            const PagedVectorRef innerPagedVector = loadEntryPagedVector(innerEntryRef, staticInfo.innerTupleLayout);
            for (auto innerIt = innerPagedVector.begin(); innerIt != innerPagedVector.end() and not matched; ++innerIt)
            {
                const auto innerRecord = *innerIt;
                const auto candidateRecord = createJoinedRecord(
                    outerRecord,
                    innerRecord,
                    runtimeInfo.windowStart,
                    runtimeInfo.windowEnd,
                    staticInfo.outerFields,
                    staticInfo.innerFields);
                /// Same truth test as the NLJ applies to its join function, so a NULL residual rejects the pair in both.
                if (activeResidual.execute(candidateRecord, executionCtx.pipelineMemoryProvider.arena))
                {
                    matched = true;
                }
            }
        }
    }
    return matched;
}

void HJOuterProbePhysicalOperator::nullFillEntryWithResidual(
    ExecutionContext& executionCtx,
    const NullFillConfig& staticInfo,
    const NullFillValues& runtimeInfo,
    const PhysicalFunction& activeResidual,
    const ChainedHashMapRef::ChainedEntryRef& outerEntryRef,
    const PagedVectorRef& outerPagedVector) const
{
    for (auto outerIt = outerPagedVector.begin(); outerIt != outerPagedVector.end(); ++outerIt)
    {
        const auto outerRecord = *outerIt;
        if (!hasResidualPartner(executionCtx, staticInfo, runtimeInfo, activeResidual, outerEntryRef, outerRecord))
        {
            auto nullRecord = createNullFilledJoinedRecord(
                outerRecord, runtimeInfo.windowStart, runtimeInfo.windowEnd, staticInfo.outerFields, staticInfo.nullSideSchema);
            executeChild(executionCtx, nullRecord);
        }
    }
}

/// NOLINTNEXTLINE(readability-function-cognitive-complexity) outer join dispatches by task type and delegates to inner/null-fill probes
void HJOuterProbePhysicalOperator::probeWindow(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    /// Parse the trigger buffer
    const auto hashJoinWindowRef = static_cast<nautilus::val<EmittedHJWindowTrigger*>>(recordBuffer.getMemArea());
    const auto leftNumberOfHashMaps
        = readValueFromMemRef<uint64_t>(getMemberRef(hashJoinWindowRef, &EmittedHJWindowTrigger::leftNumberOfHashMaps));
    const auto rightNumberOfHashMaps
        = readValueFromMemRef<uint64_t>(getMemberRef(hashJoinWindowRef, &EmittedHJWindowTrigger::rightNumberOfHashMaps));

    const auto windowInfoRef = getMemberRef(hashJoinWindowRef, &EmittedHJWindowTrigger::windowInfo);
    const nautilus::val<Timestamp> windowStart{readValueFromMemRef<uint64_t>(getMemberRef(windowInfoRef, &WindowInfo::windowStart))};
    const nautilus::val<Timestamp> windowEnd{readValueFromMemRef<uint64_t>(getMemberRef(windowInfoRef, &WindowInfo::windowEnd))};

    /// The hash map buffers themselves are stored as child buffers of the record buffer: left ones first, right ones after
    const auto recordBufferRef = BorrowedNautilusBuffer::from(recordBuffer.getReference());
    const nautilus::val<uint64_t> leftOffset{0ULL};
    /// Right-side hash maps are stored immediately after the left ones
    const nautilus::val<uint64_t>& rightOffset = leftNumberOfHashMaps;

    /// Read the probe task type to determine what work this task should perform
    const nautilus::val<ProbeTaskType> probeTaskType
        = readValueFromMemRef<uint64_t>(getMemberRef(hashJoinWindowRef, &EmittedHJWindowTrigger::probeTaskType));
    if (probeTaskType == ProbeTaskType::LEFT_NULL_FILL)
    {
        if (leftNumberOfHashMaps > 0)
        {
            performNullFillProbe(
                executionCtx,
                {.outerHashMapConfig = leftHashMapConfig,
                 .innerHashMapConfig = rightHashMapConfig,
                 .outerTupleLayout = leftTupleLayout,
                 .innerTupleLayout = rightTupleLayout,
                 .outerFields = getOrderedFieldNames(leftTupleLayout->getSchema()),
                 .innerFields = getOrderedFieldNames(rightTupleLayout->getSchema()),
                 .nullSideSchema = joinSchema.rightSchema},
                {.recordBufferRef = recordBufferRef,
                 .outerOffset = leftOffset,
                 .outerNumberOfHashMaps = leftNumberOfHashMaps,
                 .innerOffset = rightOffset,
                 .innerNumberOfHashMaps = rightNumberOfHashMaps,
                 .windowStart = windowStart,
                 .windowEnd = windowEnd});
        }
    }
    else if (probeTaskType == ProbeTaskType::RIGHT_NULL_FILL)
    {
        if (rightNumberOfHashMaps > 0)
        {
            performNullFillProbe(
                executionCtx,
                {.outerHashMapConfig = rightHashMapConfig,
                 .innerHashMapConfig = leftHashMapConfig,
                 .outerTupleLayout = rightTupleLayout,
                 .innerTupleLayout = leftTupleLayout,
                 .outerFields = getOrderedFieldNames(rightTupleLayout->getSchema()),
                 .innerFields = getOrderedFieldNames(leftTupleLayout->getSchema()),
                 .nullSideSchema = joinSchema.leftSchema},
                {.recordBufferRef = recordBufferRef,
                 .outerOffset = rightOffset,
                 .outerNumberOfHashMaps = rightNumberOfHashMaps,
                 .innerOffset = leftOffset,
                 .innerNumberOfHashMaps = leftNumberOfHashMaps,
                 .windowStart = windowStart,
                 .windowEnd = windowEnd});
        }
    }
    else if (probeTaskType == ProbeTaskType::MATCH_PAIRS)
    {
        performMatchPairsProbe(recordBufferRef, leftNumberOfHashMaps, rightNumberOfHashMaps, executionCtx, windowStart, windowEnd);
    }
    else
    {
        nautilus::invoke(
            +[](const ProbeTaskType unknownProbeTaskType)
            { throw NotImplemented("Using unknown probeTaskType {}", magic_enum::enum_name(unknownProbeTaskType)); },
            probeTaskType);
    }
}
}
