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
#include <cstddef>
#include <cstring>
#include <memory>
#include <random>
#include <utility>
#include <vector>

#include <sys/mman.h>

#include <Runtime/Allocator/SharedMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <gtest/gtest.h>

namespace NES
{
namespace
{
constexpr size_t PAGE = 4096;

TEST(SharedMemoryAllocatorTest, AllocationsAreInOneMappingThatAnotherProcessCanMap)
{
    SharedMemoryAllocator allocator{64 * PAGE};
    auto* const first = static_cast<std::byte*>(allocator.allocate(3 * PAGE, 64));
    auto* const second = static_cast<std::byte*>(allocator.allocate(10, 64));
    const auto mapping = SharedMemoryAllocator::containing(first);
    ASSERT_TRUE(mapping.has_value());
    EXPECT_TRUE(mapping->contains(first, 3 * PAGE));
    EXPECT_TRUE(mapping->contains(second, 10));
    std::memset(second, 7, 10);
    /// As a UDF process does.
    auto* const other = static_cast<std::byte*>(mmap(nullptr, mapping->size, PROT_READ, MAP_SHARED, mapping->fd, 0));
    ASSERT_NE(other, MAP_FAILED);
    EXPECT_EQ(other[second - mapping->base], std::byte{7});
    munmap(other, mapping->size);
    allocator.deallocate(first, 3 * PAGE, 64);
    allocator.deallocate(second, 10, 64);
}

TEST(SharedMemoryAllocatorTest, FreedRangesJoinAgain)
{
    SharedMemoryAllocator allocator{64 * PAGE};
    auto* const whole = allocator.allocate(64 * PAGE, 64);
    allocator.deallocate(whole, 64 * PAGE, 64);
    std::vector<std::pair<std::byte*, size_t>> live;
    std::mt19937 random{1}; /// NOLINT(cert-msc51-cpp) the same sequence each time
    for (size_t step = 0; step < 2000; ++step)
    {
        if (live.size() < 8 && random() % 2 == 0)
        {
            const size_t bytes = 1 + (random() % (7 * PAGE));
            auto* const memory = static_cast<std::byte*>(allocator.allocate(bytes, 64));
            for (const auto& [other, size] : live)
            {
                EXPECT_TRUE(memory + bytes <= other || other + size <= memory);
            }
            live.emplace_back(memory, bytes);
        }
        else if (!live.empty())
        {
            const auto index = random() % live.size();
            allocator.deallocate(live[index].first, live[index].second, 64);
            live.erase(live.begin() + static_cast<std::ptrdiff_t>(index));
        }
    }
    for (const auto& [memory, bytes] : live)
    {
        allocator.deallocate(memory, bytes, 64);
    }
    EXPECT_EQ(allocator.allocate(64 * PAGE, 64), whole);
    allocator.deallocate(whole, 64 * PAGE, 64);
}

TEST(SharedMemoryAllocatorTest, WhatDoesNotFitGetsAMappingOfItsOwn)
{
    SharedMemoryAllocator allocator{4 * PAGE};
    auto* const inside = allocator.allocate(PAGE, 64);
    auto* const outside = allocator.allocate(8 * PAGE, 64);
    ASSERT_TRUE(SharedMemoryAllocator::containing(outside).has_value());
    EXPECT_NE(SharedMemoryAllocator::containing(inside)->base, SharedMemoryAllocator::containing(outside)->base);
    allocator.deallocate(outside, 8 * PAGE, 64);
    EXPECT_FALSE(SharedMemoryAllocator::containing(outside).has_value());
    allocator.deallocate(inside, PAGE, 64);
}

/// Large values are in unpooled buffers. The processes of UDFs must see them, too.
TEST(SharedMemoryAllocatorTest, UnpooledBuffersAreInTheMappingOfThePool)
{
    const auto manager
        = BufferManager::create(1U << 24U, 0.9, BufferAlignment{64}, 4096, std::make_shared<SharedMemoryAllocator>(1U << 25U));
    const auto pooled = manager->getBufferBlocking();
    const auto mapping = SharedMemoryAllocator::containing(pooled.getAvailableMemoryArea().data());
    ASSERT_TRUE(mapping.has_value());
    for (const size_t size : {size_t{10'000}, size_t{3'000'000}, size_t{5'000'000}})
    {
        const auto unpooled = manager->getUnpooledBuffer(size);
        ASSERT_TRUE(unpooled.has_value());
        EXPECT_TRUE(mapping->contains(unpooled->getAvailableMemoryArea().data(), size));
    }
}
}
}
