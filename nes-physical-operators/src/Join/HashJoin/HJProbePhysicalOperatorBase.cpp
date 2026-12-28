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
#include <Join/HashJoin/HJProbePhysicalOperatorBase.hpp>

#include <cstdint>
#include <memory>
#include <utility>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/ForEach.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/TimestampRef.hpp>
#include <Join/StreamJoinProbePhysicalOperator.hpp>
#include <Join/StreamJoinUtil.hpp>
#include <Operators/Windows/WindowMetaData.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Time/Timestamp.hpp>
#include <nautilus/control_flow.hpp>
#include <ExecutionContext.hpp>
#include <function.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

HJProbePhysicalOperatorBase::HJProbePhysicalOperatorBase(
    const OperatorHandlerId operatorHandlerId,
    PhysicalFunction joinFunction,
    WindowMetaData windowMetaData,
    JoinSchema joinSchema,
    std::shared_ptr<PagedVectorTupleLayout> leftTupleLayout,
    std::shared_ptr<PagedVectorTupleLayout> rightTupleLayout,
    ChainedHashMapConfig leftHashMapConfig,
    ChainedHashMapConfig rightHashMapConfig)
    : StreamJoinProbePhysicalOperator(operatorHandlerId, std::move(joinFunction), std::move(windowMetaData), std::move(joinSchema))
    , leftTupleLayout(std::move(leftTupleLayout))
    , rightTupleLayout(std::move(rightTupleLayout))
    , leftHashMapConfig(std::move(leftHashMapConfig))
    , rightHashMapConfig(std::move(rightHashMapConfig))
{
}

namespace
{
/// Loads the PagedVector child buffer referenced by a chained hash map entry's value area (which stores a child-buffer index).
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

nautilus::val<bool>
HJProbePhysicalOperatorBase::keyContainsNull(const ChainedHashMapRef::ChainedEntryRef& entryRef, const ChainedHashMapConfig& hashMapConfig)
{
    nautilus::val<bool> containsNull{false};
    for (const auto& [fieldIdentifier, type, fieldOffset] : nautilus::static_iterable(hashMapConfig.fieldKeys))
    {
        /// Known while tracing, so a join on NOT NULL keys reads no key here
        if (type.nullable)
        {
            containsNull = containsNull or entryRef.getKey(fieldIdentifier).isNull();
        }
    }
    return containsNull;
}

nautilus::val<AbstractHashMapEntry*> HJProbePhysicalOperatorBase::findPartner(
    ChainedHashMapRef& otherHashMap, const ChainedHashMapRef::ChainedEntryRef& entryRef, const ChainedHashMapConfig& hashMapConfig)
{
    nautilus::val<AbstractHashMapEntry*> partner{nullptr};
    nautilus::If(not keyContainsNull(entryRef, hashMapConfig), [&] { partner = otherHashMap.findEntry(entryRef.entryRef); });
    return partner;
}

/// NOLINTNEXTLINE(readability-function-cognitive-complexity) inner join's N x N hash-map iteration is inherently deeply nested
void HJProbePhysicalOperatorBase::performMatchPairsProbe(
    const BorrowedNautilusBuffer& recordBuffer,
    nautilus::val<uint64_t> leftNumberOfHashMaps,
    nautilus::val<uint64_t> rightNumberOfHashMaps,
    ExecutionContext& executionCtx,
    const nautilus::val<Timestamp>& windowStart,
    const nautilus::val<Timestamp>& windowEnd) const
{
    const auto leftFields = getOrderedFieldNames(leftTupleLayout->getSchema());
    const auto rightFields = getOrderedFieldNames(rightTupleLayout->getSchema());

    nautilus::For(
        nautilus::val<uint64_t>{0},
        leftNumberOfHashMaps,
        [&](const nautilus::val<uint64_t>& leftHashMapIndex)
        {
            auto leftHashMapBuffer = recordBuffer.getChild(leftHashMapIndex);
            ChainedHashMapRef leftHashMap{leftHashMapBuffer, leftHashMapConfig};
            nautilus::For(
                nautilus::val<uint64_t>{0},
                rightNumberOfHashMaps,
                [&](const nautilus::val<uint64_t>& rightHashMapIndex)
                {
                    /// Right hash map buffers are stored as child buffers right after all of the left ones
                    auto rightHashMapBuffer = recordBuffer.getChild(leftNumberOfHashMaps + rightHashMapIndex);
                    const ChainedHashMapRef rightHashMap{rightHashMapBuffer, rightHashMapConfig};
                    ForEach(
                        rightHashMap,
                        [&](const nautilus::val<ChainedHashMapEntry*>& rightEntry)
                        {
                            const ChainedHashMapRef::ChainedEntryRef rightEntryRef{
                                rightEntry, rightHashMapBuffer, rightHashMapConfig.fieldKeys, rightHashMapConfig.fieldValues};
                            const PagedVectorRef rightPagedVector = loadEntryPagedVector(rightEntryRef, rightTupleLayout);
                            auto rightItStart = rightPagedVector.begin();
                            auto rightItEnd = rightPagedVector.end();

                            const auto leftEntry = findPartner(leftHashMap, rightEntryRef, rightHashMapConfig);
                            nautilus::If(
                                leftEntry != nullptr,
                                [&]
                                {
                                    const ChainedHashMapRef::ChainedEntryRef leftEntryRef{
                                        static_cast<nautilus::val<ChainedHashMapEntry*>>(leftEntry),
                                        leftHashMapBuffer,
                                        leftHashMapConfig.fieldKeys,
                                        leftHashMapConfig.fieldValues};
                                    const PagedVectorRef leftPagedVector = loadEntryPagedVector(leftEntryRef, leftTupleLayout);

                                    auto leftIt = leftPagedVector.begin();
                                    nautilus::For(
                                        [] { },
                                        [&] { return leftIt != leftPagedVector.end(); },
                                        [&] { ++leftIt; },
                                        [&]
                                        {
                                            auto rightIt = rightItStart;
                                            nautilus::For(
                                                [] { },
                                                [&] { return rightIt != rightItEnd; },
                                                [&] { ++rightIt; },
                                                [&]
                                                {
                                                    const auto leftRecord = *leftIt;
                                                    const auto rightRecord = *rightIt;
                                                    auto joinedRecord = createJoinedRecord(
                                                        leftRecord, rightRecord, windowStart, windowEnd, leftFields, rightFields);
                                                    executeChild(executionCtx, joinedRecord);
                                                });
                                        });
                                });
                        });
                });
        });
}

}
