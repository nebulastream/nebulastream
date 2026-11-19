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

#include <CollectingScanPhysicalOperator.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <DataTypes/DataTypesUtil.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <ExecutionContext.hpp>
#include <InputCollector.hpp>
#include <OperatorState.hpp>
#include <PhysicalOperator.hpp>
#include <PipelineExecutionContext.hpp>
#include <ScanPhysicalOperator.hpp>
#include <function.hpp>
#include <val.hpp>
#include <val_arith.hpp>

namespace NES
{

namespace
{
using Unit = InputCollector::Unit;

class CollectingScanState final : public OperatorState
{
public:
    explicit CollectingScanState(const nautilus::val<const Unit*>& unit) : unit(unit) { }

    nautilus::val<const Unit*> unit;
};

const Unit* collectProxy(OperatorHandler* collector, const TupleBuffer* input)
{
    return &static_cast<InputCollector*>(collector)->collect(*input);
}

void releaseProxy() noexcept
{
    InputCollector::release();
}

void repeatProxy(PipelineExecutionContext* pec, const TupleBuffer* input, const std::chrono::microseconds::rep delay)
{
    pec->repeatTask(*input, std::chrono::microseconds(delay));
}

/// The task must not emit after this call.
void repeatIfRequested(ExecutionContext& executionCtx, RecordBuffer& input, const nautilus::val<const Unit*>& unit)
{
    if (nautilus::val<bool>(*getMemberWithOffset<bool>(unit, offsetof(Unit, repeat))))
    {
        const nautilus::val<std::chrono::microseconds::rep> delay
            = *getMemberWithOffset<std::chrono::microseconds::rep>(unit, offsetof(Unit, repeatDelay));
        nautilus::invoke(repeatProxy, executionCtx.pipelineContext, input.getReference(), delay);
    }
}
}

CollectingScanPhysicalOperator::CollectingScanPhysicalOperator(ScanPhysicalOperator scan, const OperatorHandlerId collector)
    : scan(std::move(scan)), collector(collector)
{
}

void CollectingScanPhysicalOperator::open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    const auto unit = nautilus::invoke(collectProxy, executionCtx.getGlobalOperatorHandler(collector), recordBuffer.getReference());
    executionCtx.setLocalOperatorState(id, std::make_unique<CollectingScanState>(unit));
    if (nautilus::val<bool>(*getMemberWithOffset<bool>(unit, offsetof(Unit, held))))
    {
        executionCtx.setOpenReturnState(OpenReturnState::HOLD);
        /// `HOLD` skips `close`, so the repeat is requested here.
        repeatIfRequested(executionCtx, recordBuffer, unit);
        return;
    }
    executionCtx.originId = nautilus::val<OriginId>(*getMemberWithOffset<OriginId::Underlying>(unit, offsetof(Unit, origin)));
    executionCtx.watermarkTs = nautilus::val<Timestamp>(*getMemberWithOffset<Timestamp::Underlying>(unit, offsetof(Unit, watermark)));
    executionCtx.currentTs = nautilus::val<Timestamp>(*getMemberWithOffset<Timestamp::Underlying>(unit, offsetof(Unit, creation)));
    executionCtx.sequenceNumber
        = nautilus::val<SequenceNumber>(*getMemberWithOffset<SequenceNumber::Underlying>(unit, offsetof(Unit, sequenceNumber)));
    executionCtx.sequenceRangeOffset = *getMemberWithOffset<uint32_t>(unit, offsetof(Unit, rangeOffset));
    executionCtx.chunkNumber = nautilus::val<ChunkNumber>(*getMemberWithOffset<ChunkNumber::Underlying>(unit, offsetof(Unit, chunkNumber)));
    executionCtx.lastChunk = *getMemberWithOffset<bool>(unit, offsetof(Unit, lastChunk));
    /// NOTE: The children's `open` and `close` receive the input that triggered the task, whose metadata may differ from the unit's.
    openChild(executionCtx, recordBuffer);
    const nautilus::val<const TupleBuffer*> buffers = *getMemberWithOffset<const TupleBuffer*>(unit, offsetof(Unit, buffers));
    const nautilus::val<uint64_t> numberOfBuffers = *getMemberWithOffset<uint64_t>(unit, offsetof(Unit, numberOfBuffers));
    for (nautilus::val<uint64_t> b = uint64_t{0}; b < numberOfBuffers; b = b + uint64_t{1})
    {
        RecordBuffer unitBuffer{BorrowedNautilusBuffer::from(buffers + b)};
        scan.scanRecords(executionCtx, unitBuffer);
    }
    nautilus::invoke(releaseProxy);
}

void CollectingScanPhysicalOperator::close(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    closeChild(executionCtx, recordBuffer);
    const auto* const state = dynamic_cast<CollectingScanState*>(executionCtx.getLocalState(id));
    /// The repeat follows the children's close, which may emit.
    repeatIfRequested(executionCtx, recordBuffer, state->unit);
}

std::optional<PhysicalOperator> CollectingScanPhysicalOperator::getChild() const
{
    return scan.getChild();
}

void CollectingScanPhysicalOperator::setChild(PhysicalOperator child)
{
    scan.setChild(std::move(child));
}

}
