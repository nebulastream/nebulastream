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

#include <Runtime/TupleBuffer.hpp>

#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongTypeFormat.hpp> ///NOLINT: required for fmt
#include <Time/Timestamp.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <TupleBufferImpl.hpp>

namespace NES
{

TupleBuffer::TupleBuffer(const TupleBuffer& other) noexcept : controlBlock(other.controlBlock), ptr(other.ptr), size(other.size)
{
    if (controlBlock != nullptr)
    {
        controlBlock->retain();
    }
}

TupleBuffer& TupleBuffer::operator=(const TupleBuffer& other) noexcept
{
    if PLACEHOLDER_UNLIKELY (this == std::addressof(other))
    {
        return *this;
    }

    /// Override the content of this with those of `other`
    auto* const oldControlBlock = std::exchange(controlBlock, other.controlBlock);
    ptr = other.ptr;
    size = other.size;

    /// Update reference counts: If the new and old controlBlocks differ, retain the new one and release the old one.
    if (oldControlBlock != controlBlock)
    {
        retain();
        if (oldControlBlock)
        {
            oldControlBlock->release();
        }
    }
    return *this;
}

TupleBuffer& TupleBuffer::operator=(TupleBuffer&& other) noexcept
{
    /// Especially for rvalues, the following branch should most likely never be taken if the caller writes
    /// reasonable code. Therefore, this branch is considered unlikely.
    if PLACEHOLDER_UNLIKELY (this == std::addressof(other))
    {
        return *this;
    }

    /// Swap content of this with those of `other` to let the other's destructor take care of releasing the overwritten
    /// resource.
    using std::swap;
    swap(*this, other);

    return *this;
}

TupleBuffer::~TupleBuffer() noexcept
{
    release();
}

TupleBuffer& TupleBuffer::retain() noexcept
{
    if (controlBlock)
    {
        controlBlock->retain();
    }
    return *this;
}

void TupleBuffer::release() noexcept
{
    if (controlBlock)
    {
        controlBlock->release();
    }
    controlBlock = nullptr;
    ptr = nullptr;
    size = 0;
}

uint32_t TupleBuffer::getReferenceCounter() const noexcept
{
    return controlBlock ? controlBlock->getReferenceCount() : 0;
}

uint64_t TupleBuffer::getBufferSize() const noexcept
{
    return size;
}

void TupleBuffer::setNumberOfTuples(const uint64_t numberOfTuples) const noexcept
{
    controlBlock->setNumberOfTuples(numberOfTuples);
}

Timestamp TupleBuffer::getWatermark() const noexcept
{
    return controlBlock->getWatermark();
}

void TupleBuffer::setWatermark(const Timestamp value) noexcept
{
    controlBlock->setWatermark(value);
}

Timestamp TupleBuffer::getCreationTimestampInMS() const noexcept
{
    return controlBlock->getCreationTimestamp();
}

void TupleBuffer::setSequenceNumber(const SequenceNumber sequenceNumber) noexcept
{
    controlBlock->setSequenceNumber(sequenceNumber);
}

std::string TupleBuffer::getSequenceDataAsString() const noexcept
{
    return fmt::format("SeqNumber: {}, ChunkNumber: {}, LastChunk: {}", getSequenceNumber(), getChunkNumber(), isLastChunk());
}

SequenceNumber TupleBuffer::getSequenceNumber() const noexcept
{
    return controlBlock->getSequenceNumber();
}

void TupleBuffer::setPredecessor(const SequenceNumber predecessor) noexcept
{
    controlBlock->setPredecessor(predecessor);
}

SequenceNumber TupleBuffer::getPredecessor() const noexcept
{
    return controlBlock->getPredecessor();
}

void TupleBuffer::setChunkNumber(const ChunkNumber chunkNumber) noexcept
{
    controlBlock->setChunkNumber(chunkNumber);
}

void TupleBuffer::setLastChunk(const bool isLastChunk) noexcept
{
    controlBlock->setLastChunk(isLastChunk);
}

bool TupleBuffer::isLastChunk() const noexcept
{
    return controlBlock->isLastChunk();
}

void TupleBuffer::setOriginEpoch(Epoch epoch) noexcept
{
    controlBlock->setOriginEpoch(epoch);
}

[[nodiscard]] Epoch TupleBuffer::getOriginEpoch() const noexcept
{
    return controlBlock->getOriginEpoch();
}

void TupleBuffer::setCheckpointStamp(CheckpointStamp checkpointStamp) noexcept
{
    controlBlock->setCheckpointStamp(checkpointStamp);
}

[[nodiscard]] CheckpointStamp TupleBuffer::getCheckpointStamp() const noexcept
{
    return controlBlock->getCheckpointStamp();
}

[[nodiscard]] const std::vector<std::string>& TupleBuffer::getBarriers() const noexcept
{
    return controlBlock->getBarriers();
}

void TupleBuffer::setBarriers(std::vector<std::string> barriers) noexcept
{
    controlBlock->setBarriers(std::vector(barriers));
}

std::vector<std::string>& TupleBuffer::getTrace() const noexcept
{
    return controlBlock->getTrace();
}

void TupleBuffer::setTrace(std::vector<std::string> trace) noexcept
{
    controlBlock->setTrace(std::vector(trace));
}

void TupleBuffer::setCreationTimestampInMS(const Timestamp value) noexcept
{
    controlBlock->setCreationTimestamp(value);
}

void TupleBuffer::setOriginId(const OriginId id) noexcept
{
    controlBlock->setOriginId(id);
}

ChildBufferIndex TupleBuffer::storeChildBuffer(TupleBuffer& buffer) noexcept
{
    TupleBuffer empty;
    auto* control = buffer.controlBlock;
    INVARIANT(controlBlock != control, "Cannot attach buffer to self");
    const auto index = controlBlock->storeChildBuffer(control);
    std::swap(empty, buffer);
    return index;
}

TupleBuffer TupleBuffer::loadChildBuffer(ChildBufferIndex bufferIndex) const noexcept
{
    TupleBuffer childBuffer;
    const auto ret = controlBlock->loadChildBuffer(bufferIndex, childBuffer.controlBlock, childBuffer.ptr, childBuffer.size);
    INVARIANT(ret, "Cannot load tuple buffer with index={}", bufferIndex);
    return childBuffer;
}

void swap(TupleBuffer& lhs, TupleBuffer& rhs) noexcept
{
    /// Enable ADL to spell out to onlookers how swap should be used.
    using std::swap;

    swap(lhs.ptr, rhs.ptr);
    swap(lhs.size, rhs.size);
    swap(lhs.controlBlock, rhs.controlBlock);
}

std::ostream& operator<<(std::ostream& os, const TupleBuffer& buff) noexcept
{
    return os << reinterpret_cast<std::uintptr_t>(buff.ptr);
}

uint64_t TupleBuffer::getNumberOfTuples() const noexcept
{
    return controlBlock->getNumberOfTuples();
}

OriginId TupleBuffer::getOriginId() const noexcept
{
    return controlBlock->getOriginId();
}

uint32_t TupleBuffer::getNumberOfChildBuffers() const noexcept
{
    return controlBlock->getNumberOfChildBuffers();
}

ChunkNumber TupleBuffer::getChunkNumber() const noexcept
{
    return controlBlock->getChunkNumber();
}

}
