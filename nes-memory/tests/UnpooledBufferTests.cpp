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

#include <cstddef>
#include <cstdint>
#include <ctime>
#include <memory>
#include <optional>
#include <random>
#include <thread>
#include <utility>
#include <vector>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <gtest/gtest.h>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// Stores the needed size and the created tuple buffer, so that we can later check if all allocations have worked
struct TestData
{
    explicit TestData(const size_t neededSize) : neededSize(neededSize) { }

    size_t neededSize;
    std::optional<TupleBuffer> buffer;
};

std::vector<TestData> createRandomSizeAllocations(const size_t numberOfRandomAllocationSizes, const size_t min, const size_t max)
{
    PRECONDITION(min < max, "min {} > max {}", min, max);

    /// Getting a "random" seed and logging the seed to be able to rerun the test with the same random values
    const auto seed = static_cast<unsigned>(std::time(nullptr));

    /// Generate random numbers
    std::vector<TestData> randomSizeAllocations;
    randomSizeAllocations.reserve(numberOfRandomAllocationSizes);

    std::mt19937 generator(seed);
    std::uniform_int_distribution<size_t> distribution(min, max);
    for (size_t i = 0; i < numberOfRandomAllocationSizes; ++i)
    {
        randomSizeAllocations.emplace_back(distribution(generator));
    }

    return randomSizeAllocations;
}

void runAllocations(
    const size_t numberOfRandomAllocationSizes,
    const size_t minAllocationSize,
    const size_t maxAllocationSize,
    const size_t numberOfThreads)
{
    /// Creating component under test. We do not care about the pool, as we test getUnpooledBuffer(). These stress tests
    /// deliberately allocate tens of GiB of (mostly untouched) unpooled memory to exercise chunk management, so we give
    /// the unpooled pool almost the entire (very large) budget and keep the pool tiny.
    constexpr size_t stressTotalMemoryInBytes = 256ULL * 1024 * 1024 * 1024;
    constexpr double stressUnpooledFraction = 0.9999;
    constexpr uint32_t stressPoolBufferSize = 4096;
    constexpr NES::BufferAlignment bufferAlignment{64};
    const auto bufferManager = BufferManager::create(
        stressTotalMemoryInBytes,
        stressUnpooledFraction,
        bufferAlignment,
        stressPoolBufferSize,
        std::make_shared<NesDefaultMemoryAllocator>());

    /// Creating random allocation sizes
    auto randomAllocations = createRandomSizeAllocations(numberOfRandomAllocationSizes, minAllocationSize, maxAllocationSize);

    /// Running all allocations concurrently for #numberOfThreads
    std::vector<std::thread> threads;
    const auto chunkSize = numberOfThreads / numberOfRandomAllocationSizes;
    for (size_t i = 0; i < numberOfThreads; ++i)
    {
        size_t start = i * chunkSize;
        size_t end = (i == numberOfThreads - 1) ? randomAllocations.size() : start + chunkSize;

        threads.emplace_back(
            [&randomAllocations, &bufferManager](const size_t start, const size_t end)
            {
                for (size_t i = start; i < end; ++i)
                {
                    auto& allocation = randomAllocations[i];
                    allocation.buffer = bufferManager->getUnpooledBuffer(allocation.neededSize);
                }
            },
            start,
            end);
    }

    /// Wait for all threads to finish
    for (auto& thread : threads)
    {
        thread.join();
    }

    /// Checking if the allocation were successful
    for (const auto& allocation : randomAllocations)
    {
        ASSERT_TRUE(allocation.buffer.has_value());
        ASSERT_GE(allocation.buffer.value().getBufferSize(), allocation.neededSize);
    }
}


}

TEST(UnpooledBufferTests, SingleUnpooledBuffer)
{
    constexpr auto numberOfRandomAllocationSizes = 1;
    constexpr auto minAllocationSize = 10;
    constexpr auto maxAllocationSize = 100 * 1024;
    constexpr auto numberOfThreads = 1;
    runAllocations(numberOfRandomAllocationSizes, minAllocationSize, maxAllocationSize, numberOfThreads);
}

TEST(UnpooledBufferTests, MultipleUnpooledBuffer)
{
    constexpr auto numberOfRandomAllocationSizes = 1000;
    constexpr auto minAllocationSize = 10; /// 10 B
    constexpr auto maxAllocationSize = 100 * 1024; /// 100 KiB
    constexpr auto numberOfThreads = 1;
    runAllocations(numberOfRandomAllocationSizes, minAllocationSize, maxAllocationSize, numberOfThreads);
}

TEST(UnpooledBufferTests, MultipleUnpooledBufferLargeSizes)
{
    constexpr auto numberOfRandomAllocationSizes = 1000;
    constexpr auto minAllocationSize = 10 * 1024; /// 10 KiB
    constexpr auto maxAllocationSize = 100 * 1024 * 1024; /// 100 MiB
    constexpr auto numberOfThreads = 1;
    runAllocations(numberOfRandomAllocationSizes, minAllocationSize, maxAllocationSize, numberOfThreads);
}

TEST(UnpooledBufferTests, MultipleUnpooledBufferMultithreaded)
{
    constexpr auto numberOfRandomAllocationSizes = 100 * 1000;
    constexpr auto minAllocationSize = 10 * 1024; /// 1 KiB
    constexpr auto maxAllocationSize = 500 * 1024; /// 500 KiB
    constexpr auto numberOfThreads = 8;
    runAllocations(numberOfRandomAllocationSizes, minAllocationSize, maxAllocationSize, numberOfThreads);
}

/// Unpooled buffers are heap-backed and were previously unbounded, so runaway operator state could OOM-kill the worker.
/// With an explicit budget, allocation must be refused (returns std::nullopt) once the budget is reached, and must
/// succeed again once held buffers are released (the accounting is decremented on chunk deallocation).
TEST(UnpooledBufferTests, UnpooledMemoryBudgetIsEnforcedAndReleased)
{
    /// Tiny explicit unpooled budget. The pool (one buffer) is irrelevant; we only exercise getUnpooledBuffer. The total
    /// budget is sized so total * fraction yields the desired unpooled budget while leaving room for a single pooled buffer.
    constexpr size_t unpooledBudgetInBytes = 4 * 1024 * 1024; /// 4 MiB
    constexpr uint32_t poolBufferSize = 4096;
    constexpr NES::BufferAlignment bufferAlignment{64};
    constexpr size_t totalMemoryInBytes = unpooledBudgetInBytes + poolBufferSize;
    const double unpooledMemoryFraction = static_cast<double>(unpooledBudgetInBytes) / static_cast<double>(totalMemoryInBytes);
    const auto bufferManager = BufferManager::create(
        totalMemoryInBytes, unpooledMemoryFraction, bufferAlignment, poolBufferSize, std::make_shared<NesDefaultMemoryAllocator>());

    constexpr size_t allocationSize = 64 * 1024; /// 64 KiB
    constexpr size_t maxAllocations = 100 * 1000; /// generous upper bound; we expect rejection well before this

    std::vector<TupleBuffer> heldBuffers;
    bool sawRejection = false;
    for (size_t i = 0; i < maxAllocations; ++i)
    {
        auto buffer = bufferManager->getUnpooledBuffer(allocationSize);
        if (not buffer.has_value())
        {
            sawRejection = true;
            break;
        }
        heldBuffers.emplace_back(std::move(buffer.value()));
    }

    /// The budget must be enforced rather than allowing unbounded allocation ...
    ASSERT_TRUE(sawRejection);
    /// ... yet some allocations must succeed within the budget ...
    ASSERT_FALSE(heldBuffers.empty());
    /// ... and the requested payload of all held buffers stays within the budget.
    ASSERT_LE(heldBuffers.size() * allocationSize, unpooledBudgetInBytes);

    /// Releasing all held buffers frees the chunks and decrements the accounting, so allocation succeeds again.
    heldBuffers.clear();
    const auto bufferAfterRelease = bufferManager->getUnpooledBuffer(allocationSize);
    ASSERT_TRUE(bufferAfterRelease.has_value());
}

/// Releasing an older chunk must not make the manager forget the newer chunk that is still the allocation target.
TEST(UnpooledBufferTests, ReleasingOlderChunkKeepsNewerChunkAsAllocationTarget)
{
    constexpr size_t unpooledBudgetInBytes = 700 * 1000;
    constexpr uint32_t poolBufferSize = 4096;
    constexpr NES::BufferAlignment bufferAlignment{64};
    constexpr size_t totalMemoryInBytes = unpooledBudgetInBytes + poolBufferSize;
    const double unpooledMemoryFraction = static_cast<double>(unpooledBudgetInBytes) / static_cast<double>(totalMemoryInBytes);
    const auto bufferManager = BufferManager::create(
        totalMemoryInBytes, unpooledMemoryFraction, bufferAlignment, poolBufferSize, std::make_shared<NesDefaultMemoryAllocator>());

    constexpr size_t smallAllocationSize = 1024;
    constexpr size_t largeAllocationSize = 100 * 1024;

    auto bufferA = bufferManager->getUnpooledBuffer(smallAllocationSize);
    ASSERT_TRUE(bufferA.has_value());
    auto bufferB = bufferManager->getUnpooledBuffer(largeAllocationSize);
    ASSERT_TRUE(bufferB.has_value());
    /// D is carved from B's chunk, so the gap between B and D is the per-buffer layout overhead within a chunk.
    const auto bufferD = bufferManager->getUnpooledBuffer(smallAllocationSize);
    ASSERT_TRUE(bufferD.has_value());
    const auto* const endOfB = bufferB->getAvailableMemoryArea().data() + bufferB->getBufferSize();
    const auto* const endOfD = bufferD->getAvailableMemoryArea().data() + bufferD->getBufferSize();
    const auto gapBetweenBuffers = bufferD->getAvailableMemoryArea().data() - endOfB;

    bufferA.reset();

    const auto bufferC = bufferManager->getUnpooledBuffer(smallAllocationSize);
    ASSERT_TRUE(bufferC.has_value());
    EXPECT_EQ(bufferC->getAvailableMemoryArea().data(), endOfD + gapBetweenBuffers);
}
}
