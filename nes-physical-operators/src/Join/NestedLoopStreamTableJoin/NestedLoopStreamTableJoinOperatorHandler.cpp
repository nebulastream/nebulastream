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
#include <cstdint>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

NestedLoopStreamTableJoinOperatorHandler::NestedLoopStreamTableJoinOperatorHandler(
    std::vector<OriginId> tableOrigins, const std::vector<OriginId>& inputOrigins)
    : tableOrigins(std::move(tableOrigins)), tableWatermarks(this->tableOrigins), outputWatermarks(inputOrigins)
{
    PRECONDITION(!this->tableOrigins.empty(), "Stream-table join requires at least one table origin");
}

NestedLoopStreamTableJoinOperatorHandler::~NestedLoopStreamTableJoinOperatorHandler() = default;

void NestedLoopStreamTableJoinOperatorHandler::start(PipelineExecutionContext&)
{
}

void NestedLoopStreamTableJoinOperatorHandler::stop(QueryTerminationType, PipelineExecutionContext&)
{
}

void NestedLoopStreamTableJoinOperatorHandler::lock()
{
    stateMutex.lock();
}

void NestedLoopStreamTableJoinOperatorHandler::unlock()
{
    stateMutex.unlock();
}

namespace
{
TupleBuffer createPagedVectorBuffer(AbstractBufferProvider& bufferProvider, const uint64_t tupleSize)
{
    auto buffer = bufferProvider.getUnpooledBuffer(PagedVector::getMainBufferSize());
    if (!buffer.has_value())
    {
        throw BufferAllocationFailure("Could not allocate stream-table join state buffer");
    }
    PagedVector::init(buffer.value(), bufferProvider.getBufferSize(), tupleSize, false);
    return std::move(buffer.value());
}
}

TupleBuffer*
NestedLoopStreamTableJoinOperatorHandler::getOrCreateTableBuffer(AbstractBufferProvider* bufferProvider, const uint64_t tupleSize)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    if (!tableBuffer.has_value())
    {
        tableBuffer.emplace(createPagedVectorBuffer(*bufferProvider, tupleSize));
    }
    return &tableBuffer.value();
}

TupleBuffer*
NestedLoopStreamTableJoinOperatorHandler::getOrCreatePendingBuffer(AbstractBufferProvider* bufferProvider, const uint64_t tupleSize)
{
    PRECONDITION(bufferProvider != nullptr, "Buffer provider must not be null");
    if (!pendingBuffer.has_value())
    {
        pendingBuffer.emplace(createPagedVectorBuffer(*bufferProvider, tupleSize));
    }
    return &pendingBuffer.value();
}

TupleBuffer* NestedLoopStreamTableJoinOperatorHandler::getPendingBuffer()
{
    return pendingBuffer ? &pendingBuffer.value() : nullptr;
}

void NestedLoopStreamTableJoinOperatorHandler::clearPendingBuffer()
{
    pendingBuffer.reset();
}

bool NestedLoopStreamTableJoinOperatorHandler::updateTableCompletion(
    const Timestamp watermark, const SequenceData sequenceData, const OriginId originId)
{
    if (tableComplete)
    {
        return false;
    }
    const auto update = tableWatermarks.updateWatermark(inputWatermark(watermark, originId), sequenceData, originId);
    tableComplete = update.global == Timestamp{Timestamp::INFINITE_VALUE};
    return tableComplete;
}

SequenceNumber NestedLoopStreamTableJoinOperatorHandler::publishOutputWatermark(
    const Timestamp watermark, const SequenceData sequenceData, const OriginId originId, const SequenceNumber closingOutputSequence)
{
    const auto candidate = outputWatermarks.updateWatermark(inputWatermark(watermark, originId), sequenceData, originId).global;
    if (candidate <= publishedOutputWatermark)
    {
        return INVALID_SEQ_NUMBER;
    }

    publishedOutputWatermark = candidate;
    if (closingOutputSequence.getRawValue() + 1 == nextOutputSequence)
    {
        return closingOutputSequence;
    }
    return reserveOutputSequence();
}

Timestamp NestedLoopStreamTableJoinOperatorHandler::getPublishedOutputWatermark() const
{
    return publishedOutputWatermark;
}

bool NestedLoopStreamTableJoinOperatorHandler::isTableComplete() const
{
    return tableComplete;
}

bool NestedLoopStreamTableJoinOperatorHandler::isTableOrigin(const OriginId originId) const
{
    return std::ranges::contains(tableOrigins, originId);
}

Timestamp NestedLoopStreamTableJoinOperatorHandler::inputWatermark(const Timestamp watermark, const OriginId originId) const
{
    if (watermark == Timestamp{Timestamp::INVALID_VALUE} || (watermark != Timestamp{Timestamp::INFINITE_VALUE} && isTableOrigin(originId)))
    {
        return Timestamp{Timestamp::INITIAL_VALUE};
    }
    return watermark;
}

SequenceNumber NestedLoopStreamTableJoinOperatorHandler::reserveOutputSequence()
{
    return SequenceNumber{nextOutputSequence++};
}

}
