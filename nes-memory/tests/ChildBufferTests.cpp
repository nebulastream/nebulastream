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


#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <ctime>
#include <memory>
#include <random>
#include <span>
#include <utility>

#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <gtest/gtest.h>

namespace
{
constexpr uint32_t POOLED_BUFFER_SIZE = 1000;
constexpr uint32_t NUMBER_OF_POOLED_BUFFERS = 1024;
constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
constexpr double UNPOOLED_MEMORY_FRACTION = 0.9;
constexpr size_t TOTAL_MEMORY_IN_BYTES = 10 * static_cast<size_t>(NUMBER_OF_POOLED_BUFFERS) * POOLED_BUFFER_SIZE;
}

/// Testing if the buffer size stays the same during a store --> load with small, odd sizes
TEST(ChildBufferTests, StoreAndLoadChildBufferOddSizes)
{
    constexpr std::array<size_t, 6> oddSizes = {1, 3, 7, 13, 63, 127};

    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();

    for (size_t i = 0; i < std::size(oddSizes); ++i)
    {
        auto buffer = bufferManager->getUnpooledBuffer(oddSizes[i]);
        ASSERT_TRUE(buffer.has_value()) << "Failed to allocate unpooled buffer of size " << oddSizes[i];

        const auto bufferSizeBeforeStore = buffer.value().getBufferSize();
        const auto bufferIndex = baseBuffer.storeChildBuffer(buffer.value());
        EXPECT_EQ(bufferIndex.getRawValue(), i);
        EXPECT_EQ(baseBuffer.getNumberOfChildBuffers(), i + 1);

        auto loadedBuffer = baseBuffer.loadChildBuffer(bufferIndex);
        EXPECT_EQ(loadedBuffer.getBufferSize(), bufferSizeBeforeStore);
    }
}

/// Testing if the buffer size stays the same during a store --> load with power-of-2 sizes
TEST(ChildBufferTests, StoreAndLoadChildBufferPowerOfTwoSizes)
{
    constexpr std::array<size_t, 13> powerOfTwoSizes = {8, 16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768};

    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();

    for (size_t i = 0; i < std::size(powerOfTwoSizes); ++i)
    {
        auto buffer = bufferManager->getUnpooledBuffer(powerOfTwoSizes[i]);
        ASSERT_TRUE(buffer.has_value()) << "Failed to allocate unpooled buffer of size " << powerOfTwoSizes[i];

        const auto bufferSizeBeforeStore = buffer.value().getBufferSize();
        const auto bufferIndex = baseBuffer.storeChildBuffer(buffer.value());
        EXPECT_EQ(bufferIndex.getRawValue(), i);
        EXPECT_EQ(baseBuffer.getNumberOfChildBuffers(), i + 1);

        auto loadedBuffer = baseBuffer.loadChildBuffer(bufferIndex);
        EXPECT_EQ(loadedBuffer.getBufferSize(), bufferSizeBeforeStore);
    }
}

/// Testing if the buffer size stays the same during a store --> load with random sizes
TEST(ChildBufferTests, StoreAndLoadChildBufferRandomSizes)
{
    constexpr size_t minSize = 10;
    constexpr size_t maxSize = 1024;
    constexpr size_t minNumberOfRandomSizes = 100;
    constexpr size_t maxNumberOfRandomSizes = 1'000;

    /// Getting a "random" seed and logging the seed to be able to rerun the test with the same random values
    const auto seed = static_cast<unsigned>(std::time(nullptr));
    NES_INFO("ChildBufferTests seed: {}", seed);
    std::mt19937 gen{seed};
    std::uniform_int_distribution<size_t> sizeDist{minSize, maxSize};
    std::uniform_int_distribution<size_t> countDist{minNumberOfRandomSizes, maxNumberOfRandomSizes};
    const size_t numberOfRandomSizes = countDist(gen);

    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();

    for (size_t i = 0; i < numberOfRandomSizes; ++i)
    {
        const size_t randomSize = sizeDist(gen);
        auto buffer = bufferManager->getUnpooledBuffer(randomSize);
        ASSERT_TRUE(buffer.has_value()) << "Failed to allocate unpooled buffer of size " << randomSize;

        const auto bufferSizeBeforeStore = buffer.value().getBufferSize();
        const auto bufferIndex = baseBuffer.storeChildBuffer(buffer.value());
        EXPECT_EQ(bufferIndex.getRawValue(), i);
        EXPECT_EQ(baseBuffer.getNumberOfChildBuffers(), i + 1);

        auto loadedBuffer = baseBuffer.loadChildBuffer(bufferIndex);
        EXPECT_EQ(loadedBuffer.getBufferSize(), bufferSizeBeforeStore);
    }
}

/// The view of a child shows the child's memory and metadata, and writes through it reach the child
TEST(ChildBufferTests, WithChildBufferViewsTheChild)
{
    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();
    auto firstChild = bufferManager->getBufferBlocking();
    auto secondChild = bufferManager->getUnpooledBuffer(POOLED_BUFFER_SIZE * 2).value();
    auto firstChildHandle = firstChild;
    auto secondChildHandle = secondChild;
    const auto firstIndex = baseBuffer.storeChildBuffer(firstChild);
    const auto secondIndex = baseBuffer.storeChildBuffer(secondChild);

    constexpr std::array data{std::byte{1}, std::byte{2}, std::byte{3}};
    const auto viewedSize = baseBuffer.withChildBuffer(
        secondIndex,
        [&](const NES::TupleBufferView child)
        {
            EXPECT_EQ(child.getAvailableMemoryArea().data(), secondChildHandle.getAvailableMemoryArea().data());
            std::ranges::copy(data, child.getAvailableMemoryArea().begin());
            child.setNumberOfTuples(data.size());
            return child.getBufferSize();
        });

    EXPECT_EQ(viewedSize, secondChildHandle.getBufferSize());
    EXPECT_EQ(secondChildHandle.getNumberOfTuples(), data.size());
    EXPECT_TRUE(std::ranges::equal(secondChildHandle.getAvailableMemoryArea().first(data.size()), data));
    EXPECT_EQ(firstChildHandle.getNumberOfTuples(), 0);
    baseBuffer.withChildBuffer(
        firstIndex,
        [&](const NES::TupleBufferView child)
        { EXPECT_EQ(child.getAvailableMemoryArea().data(), firstChildHandle.getAvailableMemoryArea().data()); });
}

/// Viewing a child takes no reference to it
TEST(ChildBufferTests, WithChildBufferKeepsTheReferenceCount)
{
    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();
    auto child = bufferManager->getBufferBlocking();
    auto childHandle = child;
    const auto childIndex = baseBuffer.storeChildBuffer(child);
    const auto referenceCountBefore = childHandle.getReferenceCounter();

    const auto referenceCountDuring
        = baseBuffer.withChildBuffer(childIndex, [&](NES::TupleBufferView) { return childHandle.getReferenceCounter(); });

    EXPECT_EQ(referenceCountDuring, referenceCountBefore);
    EXPECT_EQ(childHandle.getReferenceCounter(), referenceCountBefore);
}

/// Replacing a child swaps it in place, takes ownership of the new buffer, and returns ownership of the previous one
TEST(ChildBufferTests, ReplaceChildBufferSwapsAndReleasesPrevious)
{
    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();
    auto firstChild = bufferManager->getBufferBlocking();
    auto secondChild = bufferManager->getBufferBlocking();
    /// Hold two extra references to firstChild so we can verify its refcount stays 3 while `previous` is held, then drops by 1 (3 -> 2).
    auto firstChildHandleA = firstChild;
    auto firstChildHandleB = firstChild;
    auto secondChildHandle = secondChild;
    const auto secondIndex = baseBuffer.storeChildBuffer(secondChild);
    const auto firstIndex = baseBuffer.storeChildBuffer(firstChild);
    EXPECT_EQ(firstChildHandleA.getReferenceCounter(), 3);

    auto replacement = bufferManager->getUnpooledBuffer(POOLED_BUFFER_SIZE * 2).value();
    constexpr std::array data{std::byte{4}, std::byte{5}, std::byte{6}};
    std::ranges::copy(data, replacement.getAvailableMemoryArea().begin());
    auto replacementHandle = replacement;
    EXPECT_EQ(replacementHandle.getReferenceCounter(), 2);

    auto previous = baseBuffer.replaceChildBuffer(firstIndex, std::move(replacement));

    EXPECT_TRUE(!replacement); /// NOLINT(bugprone-use-after-move)
    EXPECT_EQ(baseBuffer.getNumberOfChildBuffers(), 2);
    EXPECT_EQ(replacementHandle.getReferenceCounter(), 2);
    EXPECT_EQ(previous.getAvailableMemoryArea().data(), firstChildHandleA.getAvailableMemoryArea().data());
    EXPECT_EQ(previous.getBufferSize(), firstChildHandleA.getBufferSize());
    EXPECT_EQ(firstChildHandleA.getReferenceCounter(), 3);

    previous.release();
    EXPECT_EQ(firstChildHandleA.getReferenceCounter(), 2);

    baseBuffer.withChildBuffer(
        firstIndex,
        [&](const NES::TupleBufferView view)
        {
            EXPECT_EQ(view.getAvailableMemoryArea().data(), replacementHandle.getAvailableMemoryArea().data());
            EXPECT_EQ(view.getBufferSize(), replacementHandle.getBufferSize());
        });
    baseBuffer.withChildBuffer(
        secondIndex,
        [&](const NES::TupleBufferView view)
        { EXPECT_EQ(view.getAvailableMemoryArea().data(), secondChildHandle.getAvailableMemoryArea().data()); });
}

/// Discarding the returned handle when replacing an otherwise unreferenced pooled child returns it to the pool immediately.
TEST(ChildBufferTests, ReplaceChildBufferRecyclesUnreferencedPreviousChild)
{
    auto bufferManager = NES::BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NES::NesDefaultMemoryAllocator>());
    auto baseBuffer = bufferManager->getBufferBlocking();
    auto oldChild = bufferManager->getBufferBlocking();
    const auto childIndex = baseBuffer.storeChildBuffer(oldChild);
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), NUMBER_OF_POOLED_BUFFERS - 2);

    auto newChild = bufferManager->getBufferBlocking();
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), NUMBER_OF_POOLED_BUFFERS - 3);

    baseBuffer.replaceChildBuffer(childIndex, std::move(newChild));

    EXPECT_TRUE(!newChild); /// NOLINT(bugprone-use-after-move)
    EXPECT_EQ(baseBuffer.getNumberOfChildBuffers(), 1);
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), NUMBER_OF_POOLED_BUFFERS - 2);
}
