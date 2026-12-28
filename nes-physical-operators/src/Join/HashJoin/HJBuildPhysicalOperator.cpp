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

#include <Join/HashJoin/HJBuildPhysicalOperator.hpp>

#include <cstdint>
#include <functional>
#include <memory>
#include <ranges>
#include <string>
#include <utility>
#include <vector>
#include <DataTypes/UnboundSchema.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Join/HashJoin/HJOperatorHandler.hpp>
#include <Join/HashJoin/HJSlice.hpp>
#include <Join/StreamJoinBuildPhysicalOperator.hpp>
#include <Join/StreamJoinUtil.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <nautilus/control_flow.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <HashMapSlice.hpp>
#include <WindowBuildPhysicalOperator.hpp>
#include <function.hpp>
#include <options.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_enum.hpp>
#include <val_ptr.hpp>

namespace NES
{

void HJBuildPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    /// Getting the operator handler from the local state
    auto* localState = dynamic_cast<WindowOperatorBuildLocalState*>(ctx.getLocalState(id));
    auto operatorHandler = localState->getOperatorHandler();

    /// Get the current slice / hash map that we have to insert the tuple into
    const auto timestamp = timeFunction->getTs(ctx, record);
    failIfOutOfOrder(ctx, timestamp);
    auto hashMapBuffer
        = sliceStoreRef->getDataStructureRef(timestamp, ctx.workerThreadId, operatorHandler, ctx.pipelineMemoryProvider.bufferProvider);
    const auto borrowedHashMapBuffer = BorrowedNautilusBuffer::from(hashMapBuffer.asArg());

    ChainedHashMapRef hashMap{borrowedHashMapBuffer, hashMapConfig};

    /// Calling the key functions to add/update the keys to the record
    nautilus::val<bool> containsNullInKey{false};
    for (nautilus::static_val<uint64_t> i = 0; i < hashMapConfig.fieldKeys.size(); ++i)
    {
        const auto& [fieldIdentifier, type, fieldOffset] = hashMapConfig.fieldKeys[i];
        const auto& function = keyFunctions[i];
        const auto value = function.execute(record, ctx.pipelineMemoryProvider.arena);
        containsNullInKey = containsNullInKey or (value.isNullable() and value.isNull());
        record.write(fieldIdentifier, value);
    }

    /// NULL = x is never TRUE, so a tuple with a NULL key has no partner. Only the null-fill of a preserved side emits it.
    /// The hash map puts NULL keys into entries of their own, which the probes treat as unmatched
    /// (see HJProbePhysicalOperatorBase::findPartner).
    const auto insertTuple = [&]()
    {
        /// Finding or creating the entry for the provided record
        const auto hashMapEntry = hashMap.findOrCreateEntry(
            record,
            [&](const nautilus::val<AbstractHashMapEntry*>& entry)
            {
                /// If the entry for the provided keys does not exist, we need to create a new one and initialize the underyling paged vector
                const ChainedHashMapRef::ChainedEntryRef entryRefReset{
                    entry, borrowedHashMapBuffer, hashMapConfig.fieldKeys, hashMapConfig.fieldValues};
                const auto state = entryRefReset.getValueMemArea();
                const nautilus::val<uint64_t> tupleSize = getSizeInBytes(tupleLayout->getSchema());
                /// One paged vector exists per distinct key per hash map, so its pages follow the state page-size knob.
                /// Keeping the bufferSize == pageSize leads to pages coming from the pool.
                /// When the two values are not equal, the pages resort to the unpooled budget.
                const nautilus::val<uint64_t> pageSize = hashMapConfig.pageSize;
                nautilus::invoke(
                    +[](TupleBuffer* hashMapBuf,
                        uint32_t* valueMemArea,
                        AbstractBufferProvider* bufferProvider,
                        const uint64_t tupleSize,
                        const uint64_t pageSize,
                        const bool inlineRecords) -> void
                    {
                        TupleBuffer pagedVectorBuffer;
                        if (inlineRecords)
                        {
                            /// A pooled main buffer, whose space behind the header stores the first records of the key.
                            pagedVectorBuffer = bufferProvider->getBufferBlocking();
                        }
                        else if (auto unpooledBuffer = bufferProvider->getUnpooledBuffer(PagedVector::getMainBufferSize()))
                        {
                            pagedVectorBuffer = unpooledBuffer.value();
                        }
                        else
                        {
                            throw BufferAllocationFailure("No unpooled TupleBuffer available for chained hash map entry's paged vector!");
                        }
                        PagedVector::init(pagedVectorBuffer, pageSize, tupleSize, inlineRecords);
                        auto childIndex = hashMapBuf->storeChildBuffer(pagedVectorBuffer);
                        *valueMemArea = childIndex.getRawValue();
                    },
                    hashMapBuffer.asArg(),
                    static_cast<nautilus::val<uint32_t*>>(state),
                    ctx.pipelineMemoryProvider.bufferProvider,
                    tupleSize,
                    pageSize,
                    nautilus::val<bool>(inlineRecords));
            },
            ctx.pipelineMemoryProvider.bufferProvider);

        /// Inserting the tuple into the corresponding hash entry
        const ChainedHashMapRef::ChainedEntryRef entryRef{
            hashMapEntry, borrowedHashMapBuffer, hashMapConfig.fieldKeys, hashMapConfig.fieldValues};
        auto pagedVecBuffer
            = borrowedHashMapBuffer.getChildFromIndexAddress(static_cast<nautilus::val<uint32_t*>>(entryRef.getValueMemArea()));
        /// Move the owned buffer into the PagedVectorRef (which takes a NautilusBuffer), so it keeps the paged vector alive.
        PagedVectorRef pagedVectorRef{std::move(pagedVecBuffer), tupleLayout};
        pagedVectorRef.pushBack(record, ctx.pipelineMemoryProvider.bufferProvider);
    };
    if (keepNullKeys)
    {
        insertTuple();
        return;
    }
    nautilus::If(not containsNullInKey, [&] { insertTuple(); });
}

HJBuildPhysicalOperator::HJBuildPhysicalOperator(
    const OperatorHandlerId operatorHandlerId,
    const JoinBuildSideType joinBuildSide,
    std::unique_ptr<TimeFunction> timeFunction,
    std::shared_ptr<PagedVectorTupleLayout> tupleLayout,
    ChainedHashMapConfig hashMapConfig,
    std::vector<PhysicalFunction> keyFunctions,
    std::unique_ptr<SliceStoreRef> sliceStoreRef,
    const bool inlineRecords,
    const bool keepNullKeys)
    : StreamJoinBuildPhysicalOperator{
          operatorHandlerId, joinBuildSide, std::move(timeFunction), std::move(tupleLayout), std::move(sliceStoreRef)}
    , hashMapConfig(std::move(hashMapConfig))
    , keyFunctions(std::move(keyFunctions))
    , inlineRecords(inlineRecords)
    , keepNullKeys(keepNullKeys)
{
}

std::string HJBuildPhysicalOperator::describe() const
{
    return fmt::format(
        "{}, keys {}",
        StreamJoinBuildPhysicalOperator::describe(),
        fmt::join(keyFunctions | std::views::transform([](const auto& part) { return part.describe(); }), ", "));
}

}
