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

#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinOperatorHandler.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <mutex>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <BackpressureManager.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

namespace
{
std::vector<OriginId> combineOrigins(std::vector<OriginId> streamOrigins, const std::vector<OriginId>& tableOrigins)
{
    streamOrigins.insert(streamOrigins.end(), tableOrigins.begin(), tableOrigins.end());
    return streamOrigins;
}
}

NestedLoopStreamTableJoinOperatorHandler::NestedLoopStreamTableJoinOperatorHandler(
    const OriginId outputOriginId, std::vector<OriginId> streamOrigins, std::vector<OriginId> tableOrigins, const uint64_t pageSize)
    : outputOriginId(outputOriginId)
    , streamOrigins(std::move(streamOrigins))
    , tableOrigins(std::move(tableOrigins))
    , pageSize(pageSize)
    , tableWatermarks(this->tableOrigins)
    , outputWatermarks(combineOrigins(this->streamOrigins, this->tableOrigins))
{
    PRECONDITION(!this->tableOrigins.empty(), "Stream-table join requires at least one table origin");
}

NestedLoopStreamTableJoinOperatorHandler::~NestedLoopStreamTableJoinOperatorHandler() = default;

void NestedLoopStreamTableJoinOperatorHandler::start(PipelineExecutionContext& pipelineExecutionContext)
{
    const std::scoped_lock lock(stateMutex);
    PRECONDITION(!tableComplete && !tableLoadVoter, "Stream-table join must start once before table completion");
    tablePartitions.resize(pipelineExecutionContext.getNumberOfWorkerThreads());
    auto voter = pipelineExecutionContext.newInternalBackpressureVoter(outputOriginId);
    for (const auto origin : tableOrigins)
    {
        voter.releaseBackpressureTo(origin);
    }
    for (const auto origin : streamOrigins)
    {
        voter.applyBackpressureTo(origin);
    }
    tableLoadVoter.emplace(std::move(voter));
}

void NestedLoopStreamTableJoinOperatorHandler::stop(QueryTerminationType, PipelineExecutionContext&)
{
    const std::scoped_lock lock(stateMutex);
    tableLoadVoter.reset();
}

TupleBuffer NestedLoopStreamTableJoinOperatorHandler::createRowBatch(
    AbstractBufferProvider& bufferProvider, const uint64_t tupleSize, const uint64_t inlineRows) const
{
    auto buffer = bufferProvider.getUnpooledBuffer(PagedVector::getMainBufferSize() + (inlineRows * tupleSize));
    if (!buffer.has_value())
    {
        throw BufferAllocationFailure("Could not allocate stream-table join state buffer");
    }
    PagedVector::init(buffer.value(), pageSize, tupleSize, inlineRows != 0);
    return std::move(buffer.value());
}

TupleBuffer& NestedLoopStreamTableJoinOperatorHandler::tablePartition(
    const WorkerThreadId worker, AbstractBufferProvider& bufferProvider, const uint64_t tupleSize)
{
    auto& partition = tablePartitions.at(worker.getRawValue());
    if (!partition)
    {
        partition.emplace(createRowBatch(bufferProvider, tupleSize, 0));
    }
    return partition.value();
}

const TupleBuffer* NestedLoopStreamTableJoinOperatorHandler::getCompleteTable() const
{
    return tableBuffer ? &tableBuffer.value() : nullptr;
}

bool NestedLoopStreamTableJoinOperatorHandler::isTableComplete() const
{
    return tableComplete.load(std::memory_order_acquire);
}

bool NestedLoopStreamTableJoinOperatorHandler::tryQueueStreamBatch(TupleBuffer& batch)
{
    const std::scoped_lock lock(stateMutex);
    if (tableComplete.load(std::memory_order_relaxed))
    {
        return false;
    }
    pendingBatches.emplace_back(std::move(batch));
    return true;
}

std::vector<TupleBuffer> NestedLoopStreamTableJoinOperatorHandler::tryCompleteTable(
    const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    const std::scoped_lock lock(stateMutex);
    if (tableComplete.load(std::memory_order_relaxed))
    {
        return {};
    }
    const auto update = tableWatermarks.updateWatermark(inputWatermark(watermark, originId), sequenceData, originId);
    if (update.global != Timestamp{Timestamp::INFINITE_VALUE})
    {
        return {};
    }
    for (auto& partition : tablePartitions)
    {
        if (partition)
        {
            if (!tableBuffer)
            {
                tableBuffer.emplace(std::move(*partition));
            }
            else
            {
                auto source = PagedVector::load(*partition);
                PagedVector::load(*tableBuffer).movePagesFrom(source);
            }
        }
    }
    tablePartitions.clear();
    auto pending = std::exchange(pendingBatches, {});
    tableComplete.store(true, std::memory_order_release);
    tableLoadVoter.reset();
    return pending;
}

NestedLoopStreamTableJoinOperatorHandler::OutputProgress NestedLoopStreamTableJoinOperatorHandler::beginOutput()
{
    const std::scoped_lock lock(stateMutex);
    return {.sequence = nextOutputSequence++, .watermark = publishedOutputWatermark.getRawValue()};
}

NestedLoopStreamTableJoinOperatorHandler::PublishedWatermark NestedLoopStreamTableJoinOperatorHandler::publishOutputWatermark(
    const Timestamp watermark, const SequenceData sequenceData, const OriginId originId, const SequenceNumber closingOutputSequence)
{
    const std::scoped_lock lock(stateMutex);
    const auto candidate = outputWatermarks.updateWatermark(inputWatermark(watermark, originId), sequenceData, originId).global;
    if (candidate <= publishedOutputWatermark)
    {
        return {.placement = WatermarkPlacement::None};
    }
    publishedOutputWatermark = candidate;
    const auto closingSequence = closingOutputSequence.getRawValue();
    const auto highestAllocatedSequence = nextOutputSequence - 1;
    if (closingSequence == highestAllocatedSequence)
    {
        return {.placement = WatermarkPlacement::DataBuffer, .sequence = closingSequence, .watermark = candidate.getRawValue()};
    }
    return {.placement = WatermarkPlacement::EmptyBuffer, .sequence = nextOutputSequence++, .watermark = candidate.getRawValue()};
}

bool NestedLoopStreamTableJoinOperatorHandler::isTableOrigin(const OriginId originId) const
{
    return std::ranges::contains(tableOrigins, originId);
}

Timestamp NestedLoopStreamTableJoinOperatorHandler::inputWatermark(const Timestamp watermark, const OriginId originId) const
{
    constexpr Timestamp noProgress{Timestamp::INITIAL_VALUE};
    if (watermark == Timestamp{Timestamp::INVALID_VALUE})
    {
        return noProgress;
    }

    const bool tableOriginStillLoading = isTableOrigin(originId) && watermark != Timestamp{Timestamp::INFINITE_VALUE};
    return tableOriginStillLoading ? noProgress : watermark;
}

}
