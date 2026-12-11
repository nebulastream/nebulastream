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

#include <Aggregation/AggregationHashMapMerge.hpp>

#include <cstdint>
#include <memory>
#include <vector>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/HashMap/HashMap.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <function.hpp>
#include <static.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES
{

void createAggregationHashMap(
    ExecutionContext& executionCtx, const ChainedHashMapConfig& hashMapConfig, OwnedNautilusBuffer& hashMapBuffer)
{
    nautilus::invoke(
        +[](AbstractBufferProvider* bufferProvider,
            TupleBuffer* finalHashMapBuffer IF_PRECONDITION(, const uint64_t entrySize),
            const uint64_t numberOfBuckets IF_PRECONDITION(, const uint64_t pageSize),
            const uint64_t bloomBytes)
        {
            const auto neededFinalBufferSize = ChainedHashMap::calculateBufferSize(numberOfBuckets, bloomBytes);
            *finalHashMapBuffer = getBuffer(neededFinalBufferSize, *bufferProvider);
            ChainedHashMap::init(*finalHashMapBuffer IF_PRECONDITION(, entrySize), numberOfBuckets IF_PRECONDITION(, pageSize), bloomBytes);
        },
        executionCtx.pipelineMemoryProvider.bufferProvider,
        hashMapBuffer.asArg() IF_PRECONDITION(, nautilus::val<uint64_t>{hashMapConfig.entrySize}),
        nautilus::val<uint64_t>{hashMapConfig.numberOfBuckets} IF_PRECONDITION(, nautilus::val<uint64_t>{hashMapConfig.pageSize}),
        nautilus::val<uint64_t>{hashMapConfig.bloomFilterMemAreaSize()});
}

void combineAggregationHashMap(
    ExecutionContext& executionCtx,
    const ChainedHashMapConfig& hashMapConfig,
    const std::vector<std::shared_ptr<AggregationPhysicalFunction>>& aggregationFunctions,
    const BorrowedNautilusBuffer& target,
    const BorrowedNautilusBuffer& source)
{
    ChainedHashMapRef targetMap{target, hashMapConfig};
    const ChainedHashMapRef currentMap{source, hashMapConfig};
    for (const auto entry : currentMap)
    {
        const ChainedHashMapRef::ChainedEntryRef entryRef{entry, source, hashMapConfig.fieldKeys, hashMapConfig.fieldValues};

        targetMap.insertOrUpdateEntry(
            entryRef.entryRef,
            [fieldKeys = hashMapConfig.fieldKeys,
             fieldValues = hashMapConfig.fieldValues,
             &executionCtx,
             &entryRef,
             &aggregationPhysicalFunctions = aggregationFunctions,
             pinnedFinalBuffer = target,
             source](const nautilus::val<AbstractHashMapEntry*>& entryOnUpdate)
            {
                const ChainedHashMapRef::ChainedEntryRef entryRefOnInsert{entryOnUpdate, pinnedFinalBuffer, fieldKeys, fieldValues};
                auto globalState = static_cast<nautilus::val<AggregationState*>>(entryRefOnInsert.getValueMemArea());
                auto entryRefState = static_cast<nautilus::val<AggregationState*>>(entryRef.getValueMemArea());
                for (const auto& aggFunction : nautilus::static_iterable(aggregationPhysicalFunctions))
                {
                    aggFunction->combine(
                        globalState, pinnedFinalBuffer, entryRefState, source, executionCtx.pipelineMemoryProvider);
                    globalState = globalState + aggFunction->getSizeOfStateInBytes();
                    entryRefState = entryRefState + aggFunction->getSizeOfStateInBytes();
                }
            },
            [fieldKeys = hashMapConfig.fieldKeys,
             fieldValues = hashMapConfig.fieldValues,
             &executionCtx,
             &entryRef,
             &aggregationPhysicalFunctions = aggregationFunctions,
             pinnedFinalBuffer = target,
             source](const nautilus::val<AbstractHashMapEntry*>& entryOnInsert)
            {
                const ChainedHashMapRef::ChainedEntryRef entryRefOnInsert{entryOnInsert, pinnedFinalBuffer, fieldKeys, fieldValues};
                auto globalState = static_cast<nautilus::val<AggregationState*>>(entryRefOnInsert.getValueMemArea());
                auto entryRefStatePtr = static_cast<nautilus::val<AggregationState*>>(entryRef.getValueMemArea());
                for (const auto& aggFunction : nautilus::static_iterable(aggregationPhysicalFunctions))
                {
                    aggFunction->reset(globalState, pinnedFinalBuffer, executionCtx.pipelineMemoryProvider);
                    aggFunction->combine(
                        globalState, pinnedFinalBuffer, entryRefStatePtr, source, executionCtx.pipelineMemoryProvider);
                    globalState = globalState + aggFunction->getSizeOfStateInBytes();
                    entryRefStatePtr = entryRefStatePtr + aggFunction->getSizeOfStateInBytes();
                }
            },
            executionCtx.pipelineMemoryProvider.bufferProvider);
    }
}

}
