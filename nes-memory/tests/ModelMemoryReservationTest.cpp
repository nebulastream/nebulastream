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
#include <limits>
#include <memory>
#include <optional>
#include <utility>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/ModelMemoryReservation.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

namespace
{
constexpr size_t TOTAL_MEMORY_IN_BYTES = 1024 * 1024;
constexpr double UNPOOLED_MEMORY_FRACTION = 0.5;
constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
constexpr uint32_t BUFFER_SIZE = 4096;
constexpr size_t MODEL_MEMORY_IN_BYTES = 100 * 1024;

std::shared_ptr<BufferManager> createBufferManager(const size_t modelMemoryInBytes)
{
    return BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>(),
        modelMemoryInBytes);
}
}

TEST(ModelMemoryReservationTest, BudgetIsEnforcedAndReleased)
{
    const auto bufferManager = createBufferManager(MODEL_MEMORY_IN_BYTES);

    auto first = bufferManager->reserveModelMemory(60U * 1024);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(bufferManager->getReservedModelMemory(), 60U * 1024);

    EXPECT_FALSE(bufferManager->reserveModelMemory(50U * 1024).has_value());
    EXPECT_EQ(bufferManager->getReservedModelMemory(), 60U * 1024);

    first.reset();
    EXPECT_EQ(bufferManager->getReservedModelMemory(), 0U);

    const auto whole = bufferManager->reserveModelMemory(MODEL_MEMORY_IN_BYTES);
    ASSERT_TRUE(whole.has_value());
    EXPECT_EQ(whole->getBytes(), MODEL_MEMORY_IN_BYTES);
    EXPECT_FALSE(bufferManager->reserveModelMemory(1U).has_value());
}

TEST(ModelMemoryReservationTest, BuffersDoNotUseTheModelBudget)
{
    const auto bufferManager = createBufferManager(MODEL_MEMORY_IN_BYTES);
    const auto reservation = bufferManager->reserveModelMemory(MODEL_MEMORY_IN_BYTES);
    ASSERT_TRUE(reservation.has_value());

    /// Small request: the unpooled allocator budgets 10x the rolling average per chunk (UnpooledChunksManager.cpp:120).
    EXPECT_TRUE(bufferManager->getUnpooledBuffer(4U * 1024).has_value());
    EXPECT_TRUE(bufferManager->getBufferNoBlocking().has_value());
    EXPECT_EQ(bufferManager->getReservedModelMemory(), MODEL_MEMORY_IN_BYTES);
}

TEST(ModelMemoryReservationTest, DefaultBudgetIsUnbounded)
{
    const auto bufferManager = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    EXPECT_EQ(bufferManager->getModelMemoryBudget(), std::numeric_limits<size_t>::max());
    EXPECT_TRUE(bufferManager->reserveModelMemory(std::numeric_limits<size_t>::max() / 2).has_value());
}

TEST(ModelMemoryReservationTest, MoveTransfersTheReservation)
{
    const auto bufferManager = createBufferManager(MODEL_MEMORY_IN_BYTES);
    auto source = bufferManager->reserveModelMemory(10U * 1024);
    ASSERT_TRUE(source.has_value());

    std::optional<ModelMemoryReservation> target = std::move(source);
    source.reset();
    EXPECT_EQ(bufferManager->getReservedModelMemory(), 10U * 1024);

    target.reset();
    EXPECT_EQ(bufferManager->getReservedModelMemory(), 0U);
}

/// INVARIANT macros are compiled out in Release and Benchmark builds (via NO_ASSERT), so the death test would pass vacuously there.
#ifndef NO_ASSERT
/// Every query is gone when the worker shuts down, so a reservation still alive then is a leak.
TEST(ModelMemoryReservationTest, ShutdownWithALiveReservationIsALeak)
{
    ASSERT_DEATH_DEBUG(
        {
            auto bufferManager = createBufferManager(MODEL_MEMORY_IN_BYTES);
            [[maybe_unused]] auto reservation = bufferManager->reserveModelMemory(10U * 1024);
            bufferManager->destroy();
        },
        "");
}
#endif

}
