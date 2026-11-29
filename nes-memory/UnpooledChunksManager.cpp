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


#include <Runtime/UnpooledChunksManager.hpp>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <memory_resource>
#include <numeric>
#include <optional>
#include <ranges>
#include <thread>
#include <utility>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <fmt/format.h>
#include <folly/Synchronized.h>
#include <sanitizer/asan_interface.h>
#include <ErrorHandling.hpp>
#include <TupleBufferImpl.hpp>

namespace NES
{
UnpooledChunksManager::UnpooledChunksManager(
    std::shared_ptr<std::pmr::memory_resource> memoryResource, const size_t unpooledMemoryBudgetInBytes)
    : memoryResource(std::move(memoryResource)), unpooledMemoryBudgetInBytes(unpooledMemoryBudgetInBytes)
{
}

UnpooledChunksManager::UnpooledChunk::UnpooledChunk(const uint64_t windowSize) : lastAllocateChunkKey(nullptr), rollingAverage(windowSize)
{
}

void UnpooledChunksManager::UnpooledChunk::emplaceChunkControlBlock(
    uint8_t* chunkKey, std::unique_ptr<detail::MemorySegment> newMemorySegment)
{
    auto& curUnpooledChunk = chunks.at(chunkKey);
    curUnpooledChunk.unpooledMemorySegments.emplace_back(std::move(newMemorySegment));
}

std::shared_ptr<folly::Synchronized<UnpooledChunksManager::UnpooledChunk>> UnpooledChunksManager::getChunk(const std::thread::id threadId)
{
    auto upgradeLockedUnpooledBuffers = allLocalUnpooledBuffers.ulock();
    if (const auto existingChunk = upgradeLockedUnpooledBuffers->find(threadId); existingChunk != upgradeLockedUnpooledBuffers->cend())
    {
        return existingChunk->second;
    }

    /// We have seen a new thread id and need to create a new UnpooledBufferChunkData for it
    auto newUnpooledBuffer = std::make_shared<folly::Synchronized<UnpooledChunk>>(UnpooledChunk(ROLLING_AVERAGE_UNPOOLED_BUFFER_SIZE));
    upgradeLockedUnpooledBuffers.moveFromUpgradeToWrite()->emplace(threadId, newUnpooledBuffer);
    return newUnpooledBuffer;
}

size_t UnpooledChunksManager::getNumberOfUnpooledBuffers() const
{
    const auto lockedAllBufferChunkData = allLocalUnpooledBuffers.rlock();
    size_t numOfUnpooledBuffers = 0;
    for (const auto& chunkData : *lockedAllBufferChunkData | std::views::values)
    {
        const auto rLockedChunkData = chunkData->rlock();
        numOfUnpooledBuffers += std::accumulate(
            rLockedChunkData->chunks.begin(),
            rLockedChunkData->chunks.end(),
            0,
            [](const auto& sum, const auto& item) { return sum + item.second.activeMemorySegments; });
    }
    return numOfUnpooledBuffers;
}

std::pair<uint8_t*, uint8_t*> UnpooledChunksManager::allocateSpace(
    const std::thread::id threadId, const size_t payloadSize, const size_t redzoneSize, const size_t alignment)
{
    /// There exist two possibilities that can happen
    /// 1. We have enough space in an already allocated chunk or 2. we need to allocate a new chunk of memory

    const auto lockedLocalUnpooledBufferData = getChunk(threadId)->wlock();
    const auto neededSize = redzoneSize + payloadSize;
    auto& localLastAllocatedChunkKey = lockedLocalUnpooledBufferData->lastAllocateChunkKey;
    auto& localUnpooledBufferChunkStorage = lockedLocalUnpooledBufferData->chunks;

    /// A large buffer gets a chunk of its own size, which is freed with it. In a shared chunk, sized by ten times the rolling
    /// average, it would make every following chunk of the thread that large, and a small buffer that lives longer in the same
    /// chunk would keep the whole chunk (and its budget) until it is released. Large buffers neither enter the rolling average
    /// nor replace the thread's current shared chunk.
    if (payloadSize >= LARGE_BUFFER_SIZE)
    {
        const auto exactSize = (neededSize + 4095U) & ~4095U; /// Round to the nearest multiple of 4KB (page size)
        const auto budgetedSize = (payloadSize + 4095U) & ~4095U;
        const auto bytesInUseBefore = currentlyAllocatedUnpooledBytes->fetch_add(budgetedSize, std::memory_order_relaxed);
        if (bytesInUseBefore >= unpooledMemoryBudgetInBytes || budgetedSize > unpooledMemoryBudgetInBytes - bytesInUseBefore)
        {
            currentlyAllocatedUnpooledBytes->fetch_sub(budgetedSize, std::memory_order_relaxed);
            NES_WARNING(
                "Unpooled memory budget of {}B would be exceeded by a {}B buffer ({}B already in use); refusing allocation.",
                unpooledMemoryBudgetInBytes,
                budgetedSize,
                bytesInUseBefore);
            return {};
        }
        auto* const memory = static_cast<uint8_t*>(memoryResource->allocate(exactSize, alignment));
        if (memory == nullptr)
        {
            currentlyAllocatedUnpooledBytes->fetch_sub(budgetedSize, std::memory_order_relaxed);
            NES_WARNING("Could not allocate {} bytes for an unpooled buffer!", exactSize);
            return {};
        }
        ASAN_POISON_MEMORY_REGION(memory, exactSize);
        auto& ownChunk = localUnpooledBufferChunkStorage[memory];
        ownChunk.startOfChunk = memory;
        ownChunk.totalSize = exactSize;
        ownChunk.budgetedSize = budgetedSize;
        ownChunk.usedSize = neededSize;
        ownChunk.activeMemorySegments = 1;
        return {memory, memory};
    }

    const auto newRollingAverage = static_cast<size_t>(lockedLocalUnpooledBufferData->rollingAverage.add(payloadSize));
    if (localUnpooledBufferChunkStorage.contains(localLastAllocatedChunkKey))
    {
        if (auto& currentAllocatedChunk = localUnpooledBufferChunkStorage.at(localLastAllocatedChunkKey);
            currentAllocatedChunk.usedSize + neededSize < currentAllocatedChunk.totalSize)
        {
            /// There is enough space in the last allocated chunk. Thus, we can create a tuple buffer from the available space
            const auto localMemoryForNewTupleBuffer = currentAllocatedChunk.startOfChunk + currentAllocatedChunk.usedSize;
            const auto localKeyForUnpooledBufferChunk = localLastAllocatedChunkKey;
            currentAllocatedChunk.activeMemorySegments += 1;
            currentAllocatedChunk.usedSize += neededSize;
            NES_TRACE(
                "Added tuple buffer {} of {}B to: {}",
                fmt::ptr(localMemoryForNewTupleBuffer),
                neededSize,
                fmt::format("{}", currentAllocatedChunk));
            return {localKeyForUnpooledBufferChunk, localMemoryForNewTupleBuffer};
        }
    }

    /// The last allocated chunk is not enough. Thus, we need to allocate a new chunk and insert it into the unpooled buffer storage
    /// The memory to allocate must be larger than bufferSize, while also taking the rolling average into account.
    /// For now, we allocate multiple localLastAllocateChunkKeyrolling averages. If this is too small for the current bufferSize, we allocate at least the bufferSize
    const auto budgetedAllocationSizeExact = std::max(payloadSize, newRollingAverage * NUM_PRE_ALLOCATED_CHUNKS);
    const auto budgetedAllocationSize = (budgetedAllocationSizeExact + 4095U) & ~4095U; /// Round to the nearest multiple of 4KB (page size)
    const auto newAllocationSizeExact = std::max(neededSize, (newRollingAverage + redzoneSize) * NUM_PRE_ALLOCATED_CHUNKS);
    const auto newAllocationSize = (newAllocationSizeExact + 4095U) & ~4095U; /// Round to the nearest multiple of 4KB (page size)

    /// Enforce the global unpooled-memory budget before touching the allocator. ASan-only redzones are excluded so
    /// instrumentation does not change whether the same logical workload fits the configured production budget.
    const auto bytesInUseBefore = currentlyAllocatedUnpooledBytes->fetch_add(budgetedAllocationSize, std::memory_order_relaxed);
    /// Underflow-safe budget check: bytesInUseBefore + budgetedAllocationSize can wrap size_t (and SIZE_MAX is the
    /// unbounded sentinel), and concurrent fetch_adds can transiently push bytesInUseBefore past the budget.
    if (bytesInUseBefore >= unpooledMemoryBudgetInBytes || budgetedAllocationSize > unpooledMemoryBudgetInBytes - bytesInUseBefore)
    {
        currentlyAllocatedUnpooledBytes->fetch_sub(budgetedAllocationSize, std::memory_order_relaxed);
        NES_WARNING(
            "Unpooled memory budget of {}B would be exceeded by a {}B chunk ({}B already in use); refusing allocation.",
            unpooledMemoryBudgetInBytes,
            budgetedAllocationSize,
            bytesInUseBefore);
        return {};
    }

    auto* const newlyAllocatedMemory = static_cast<uint8_t*>(memoryResource->allocate(newAllocationSize, alignment));
    if (newlyAllocatedMemory == nullptr)
    {
        currentlyAllocatedUnpooledBytes->fetch_sub(budgetedAllocationSize, std::memory_order_relaxed);
        NES_WARNING("Could not allocate {} bytes for unpooled chunk!", newAllocationSize);
        return {};
    }

    /// Poison the whole freshly allocated chunk. As buffers are carved out of it, only their data regions are
    /// unpoisoned (see getUnpooledBuffer), so the unallocated tail and the per-buffer leading redzones stay
    /// poisoned. The control blocks themselves are heap-allocated (wrapped) and thus protected by ASan's own
    /// heap redzones. ASAN_* are no-ops without ASan.
    ASAN_POISON_MEMORY_REGION(newlyAllocatedMemory, newAllocationSize);

    /// Updating the local last allocate chunk key and adding the new chunk to the local chunk storage
    localLastAllocatedChunkKey = newlyAllocatedMemory;
    const auto localKeyForUnpooledBufferChunk = newlyAllocatedMemory;
    const auto localMemoryForNewTupleBuffer = newlyAllocatedMemory;
    auto& currentAllocatedChunk = localUnpooledBufferChunkStorage[localKeyForUnpooledBufferChunk];
    currentAllocatedChunk.startOfChunk = newlyAllocatedMemory;
    currentAllocatedChunk.totalSize = newAllocationSize;
    currentAllocatedChunk.budgetedSize = budgetedAllocationSize;
    currentAllocatedChunk.usedSize += neededSize;
    currentAllocatedChunk.activeMemorySegments += 1;
    NES_TRACE("Created new chunk {} for tuple buffer {} of {}B", currentAllocatedChunk, fmt::ptr(localMemoryForNewTupleBuffer), neededSize);
    return {localKeyForUnpooledBufferChunk, localMemoryForNewTupleBuffer};
}

std::optional<TupleBuffer>
UnpooledChunksManager::getUnpooledBuffer(const size_t neededSize, size_t alignment, const std::shared_ptr<BufferRecycler>& bufferRecycler)
{
    const auto threadId = std::this_thread::get_id();

    /// Each unpooled buffer occupies [ redzone | data region ] inside its chunk. Unlike the pooled layout,
    /// no space is reserved for the control block here: it is heap-allocated (the wrapped MemorySegment
    /// constructor), so reserving sizeof(BufferControlBlock) bytes per buffer would only waste memory. The
    /// leading redzone is poisoned under ASan (see allocateSpace) to separate adjacent data regions and
    /// collapses to 0 without ASan. We must keep the data region aligned (ARM SIGBUSes on unaligned atomic
    /// access), so both the redzone and the data size are aligned.
    const auto alignedBufferSize = alignBufferSize(neededSize, alignment);
    const auto redzoneSize = alignBufferSize(detail::CONTROL_BLOCK_REDZONE_SIZE, alignment);

    /// Getting space from the unpooled chunks manager
    const auto& [localKeyForUnpooledBufferChunk, localMemoryForNewTupleBuffer]
        = this->allocateSpace(threadId, alignedBufferSize, redzoneSize, alignment);

    /// allocateSpace returns a null pair when the budget is exhausted or the underlying allocation failed. Signal this
    /// to the caller as an empty optional (callers turn it into CannotAllocateBuffer/BufferAllocationFailure) instead of
    /// constructing a TupleBuffer over a null payload.
    if (localMemoryForNewTupleBuffer == nullptr)
    {
        return std::nullopt;
    }

    /// Creating a new memory segment, and adding it to the unpooledMemorySegments
    const auto chunk = this->getChunk(threadId);
    auto memSegment = std::make_unique<detail::MemorySegment>(
        localMemoryForNewTupleBuffer + redzoneSize,
        alignedBufferSize,
        [copyOfMemoryResource = this->memoryResource,
         copyOLastChunkPtr = localKeyForUnpooledBufferChunk,
         copyOfChunk = chunk,
         copyOfBufferSize = alignedBufferSize,
         copyOfAlignment = alignment,
         copyOfAllocatedBytes = currentlyAllocatedUnpooledBytes](detail::MemorySegment* memorySegment, BufferRecycler*)
        {
            /// The buffer has been released: re-poison its data region to trap use-after-free until the chunk is freed.
            ASAN_POISON_MEMORY_REGION(memorySegment->ptr, copyOfBufferSize);
            auto lockedLocalUnpooledBufferData = copyOfChunk->wlock();
            auto& curUnpooledChunk = lockedLocalUnpooledBufferData->chunks[copyOLastChunkPtr];
            INVARIANT(
                curUnpooledChunk.activeMemorySegments > 0,
                "curUnpooledChunk.activeMemorySegments must be larger than 0 but is {}",
                curUnpooledChunk.activeMemorySegments);
            curUnpooledChunk.activeMemorySegments -= 1;
            memorySegment->size = 0;
            if (curUnpooledChunk.activeMemorySegments == 0)
            {
                /// All memory segments have been removed, therefore, we can deallocate the unpooled chunk
                const auto extractedChunk = lockedLocalUnpooledBufferData->chunks.extract(copyOLastChunkPtr);
                const auto& extractedChunkControlBlock = extractedChunk.mapped();
                /// A large buffer's own chunk is never the current shared chunk, which stays in use.
                if (lockedLocalUnpooledBufferData->lastAllocateChunkKey == copyOLastChunkPtr)
                {
                    lockedLocalUnpooledBufferData->lastAllocateChunkKey = nullptr;
                }
                lockedLocalUnpooledBufferData.unlock();
                /// Clear all poison (redzones + released data regions) before returning the chunk to the allocator.
                ASAN_UNPOISON_MEMORY_REGION(extractedChunkControlBlock.startOfChunk, extractedChunkControlBlock.totalSize);
                copyOfMemoryResource->deallocate(
                    extractedChunkControlBlock.startOfChunk, extractedChunkControlBlock.totalSize, copyOfAlignment);
                copyOfAllocatedBytes->fetch_sub(extractedChunkControlBlock.budgetedSize, std::memory_order_relaxed);
            }
        });

    auto* leakedMemSegment = memSegment.get();
    {
        /// Inserting the memory segment into the unpooled buffer storage
        const auto lockedLocalUnpooledBufferData = chunk->wlock();
        lockedLocalUnpooledBufferData->emplaceChunkControlBlock(localKeyForUnpooledBufferChunk, std::move(memSegment));
    }

    if (leakedMemSegment->controlBlock->prepare(bufferRecycler))
    {
        /// Hand the data region to the caller: unpoison it. The leading redzone before it stays poisoned.
        ASAN_UNPOISON_MEMORY_REGION(leakedMemSegment->ptr, leakedMemSegment->size);
        return TupleBuffer{leakedMemSegment->controlBlock.get(), leakedMemSegment->ptr, leakedMemSegment->size};
    }
    throw InvalidRefCountForBuffer("[BufferManager] got buffer with invalid reference counter");
}

}
