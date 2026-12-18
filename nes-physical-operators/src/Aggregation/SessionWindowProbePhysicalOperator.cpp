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

#include <Aggregation/SessionWindowProbePhysicalOperator.hpp>

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>
#include <Aggregation/AggregationProbePhysicalOperator.hpp>
#include <Aggregation/Function/AggregationPhysicalFunction.hpp>
#include <Aggregation/SessionWindowOperatorHandler.hpp>
#include <DataTypes/VarVal.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Operators/Windows/WindowMetaData.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <function.hpp>
#include <select.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

SessionWindowProbePhysicalOperator::SessionWindowProbePhysicalOperator(
    ChainedHashMapConfig hashMapConfig,
    std::vector<std::shared_ptr<AggregationPhysicalFunction>> aggregationFunctions,
    const OperatorHandlerId operatorHandlerId,
    WindowMetaData windowMetaData,
    const uint64_t gap)
    : AggregationProbePhysicalOperator(
          std::move(hashMapConfig), std::move(aggregationFunctions), operatorHandlerId, std::move(windowMetaData))
    , gap(gap)
{
    PRECONDITION(gap > 0 && aggregationPhysicalFunctions.size() >= 2, "Sessions need a positive gap and both timestamp bounds");
    probeWatermarks = true;
}

void SessionWindowProbePhysicalOperator::probeWindow(ExecutionContext& ctx, RecordBuffer& recordBuffer) const
{
    OwnedNautilusBuffer merged;
    if (recordBuffer.getNumRecords() != nautilus::val<uint64_t>{0})
    {
        mergeWindow(ctx, recordBuffer, merged);
    }

    const auto handler = ctx.getGlobalOperatorHandler(operatorHandlerId);
    ctx.watermarkTs = nautilus::val<Timestamp>{nautilus::invoke(
        +[](OperatorHandler* handler, Timestamp input)
        { return dynamic_cast<SessionWindowOperatorHandler&>(*handler).outputWatermark(input).getRawValue(); },
        handler,
        recordBuffer.getWatermarkTs())};
    if (nautilus::invoke(
            +[](OperatorHandler* handler, SequenceNumber sequence, Timestamp watermark, TupleBuffer* merged)
            { return dynamic_cast<SessionWindowOperatorHandler&>(*handler).enqueue(sequence, watermark, std::move(*merged)); },
            handler,
            recordBuffer.getSequenceNumber(),
            recordBuffer.getWatermarkTs(),
            merged.asArg()))
    {
        OwnedNautilusBuffer previous;
        OwnedNautilusBuffer current;
        while (nautilus::invoke(
            +[](OperatorHandler* handler, TupleBuffer* previous, TupleBuffer* current)
            { return dynamic_cast<SessionWindowOperatorHandler&>(*handler).next(*previous, *current); },
            handler,
            previous.asArg(),
            current.asArg()))
        {
            applySlice(ctx, previous, current);
        }
    }
}

void SessionWindowProbePhysicalOperator::applySlice(
    ExecutionContext& ctx, const OwnedNautilusBuffer& previous, const OwnedNautilusBuffer& current) const
{
    const ChainedHashMapRef openSessions{previous, hashMapConfig};
    const auto hasNextSlice = current.isValid();
    nautilus::val<uint64_t> earliestExtended{Timestamp::INFINITE_VALUE};
    const auto startField = windowMetaData.startField.getFullyQualifiedName();
    const auto endField = windowMetaData.endField.getFullyQualifiedName();
    const auto& first = aggregationPhysicalFunctions.at(0);
    const auto& last = aggregationPhysicalFunctions.at(1);
    for (const auto entry : openSessions)
    {
        const ChainedHashMapRef::ChainedEntryRef oldEntry{entry, previous, hashMapConfig.fieldKeys, hashMapConfig.fieldValues};
        auto oldState = static_cast<nautilus::val<AggregationState*>>(oldEntry.getValueMemArea());
        const auto bounds = last->lower(oldState + first->getSizeOfStateInBytes(), previous, ctx.pipelineMemoryProvider);
        const auto sessionEnd = bounds.read(endField).getRawValueAs<nautilus::val<uint64_t>>() + nautilus::val<uint64_t>{gap};
        nautilus::val<bool> extended = false;
        if (hasNextSlice)
        {
            ChainedHashMapRef nextSlice{current, hashMapConfig};
            if (const auto match = nextSlice.findEntry(oldEntry.entryRef); match != nullptr)
            {
                const ChainedHashMapRef::ChainedEntryRef newEntry{match, current, hashMapConfig.fieldKeys, hashMapConfig.fieldValues};
                auto newState = static_cast<nautilus::val<AggregationState*>>(newEntry.getValueMemArea());
                const auto nextBounds = first->lower(newState, current, ctx.pipelineMemoryProvider);
                if (nextBounds.read(startField).getRawValueAs<nautilus::val<uint64_t>>() <= sessionEnd)
                {
                    const auto previousBounds = first->lower(oldState, previous, ctx.pipelineMemoryProvider);
                    const auto start = previousBounds.read(startField).getRawValueAs<nautilus::val<uint64_t>>();
                    earliestExtended = nautilus::select(start < earliestExtended, start, earliestExtended);
                    for (const auto& function : nautilus::static_iterable(aggregationPhysicalFunctions))
                    {
                        function->combine(newState, current, oldState, previous, ctx.pipelineMemoryProvider);
                        newState = newState + function->getSizeOfStateInBytes();
                        oldState = oldState + function->getSizeOfStateInBytes();
                    }
                    extended = true;
                }
            }
        }
        if (not extended)
        {
            auto record = lowerEntry(ctx, oldEntry, previous);
            record.write(endField, sessionEnd);
            executeChild(ctx, record);
        }
    }
    ctx.watermarkTs = nautilus::val<Timestamp>{nautilus::invoke(
        +[](OperatorHandler* handler, uint64_t earliest)
        { return dynamic_cast<SessionWindowOperatorHandler&>(*handler).finishSlice(Timestamp{earliest}).getRawValue(); },
        ctx.getGlobalOperatorHandler(operatorHandlerId),
        earliestExtended)};
}

}
