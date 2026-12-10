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

#include <StreamOrderGate.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <random>
#include <thread>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <gtest/gtest.h>

namespace NES
{
namespace
{
constexpr size_t TOTAL_MEMORY_IN_BYTES = 1024 * 1024;
constexpr double UNPOOLED_MEMORY_FRACTION = 0.1;
constexpr uint32_t BUFFER_SIZE = 64;

class StreamOrderGateTest : public ::testing::Test
{
protected:
    std::shared_ptr<BufferManager> bufferManager = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());

    TupleBuffer buffer(const uint64_t sequenceNumber, const uint64_t chunkNumber = 1, const bool lastChunk = true) const
    {
        auto buffer = bufferManager->getBufferBlocking();
        buffer.setSequenceNumber(SequenceNumber(sequenceNumber));
        buffer.setChunkNumber(ChunkNumber(chunkNumber));
        buffer.setLastChunk(lastChunk);
        return buffer;
    }
};

TEST_F(StreamOrderGateTest, LetsBuffersThroughInSequenceOrder)
{
    StreamOrderGate gate;
    const auto first = buffer(1);
    const auto second = buffer(2);
    const auto third = buffer(3);

    /// The third buffer arrives first, so the query engine repeats it.
    EXPECT_FALSE(gate.tryEnter(third));
    EXPECT_FALSE(gate.tryEnter(second));
    ASSERT_TRUE(gate.tryEnter(first));
    gate.leave();
    /// A buffer that already passed does not enter again.
    EXPECT_FALSE(gate.tryEnter(first));
    EXPECT_FALSE(gate.tryEnter(third));
    ASSERT_TRUE(gate.tryEnter(second));
    gate.leave();
    ASSERT_TRUE(gate.tryEnter(third));
    gate.leave();
}

TEST_F(StreamOrderGateTest, HeldGateLetsNoBufferThrough)
{
    StreamOrderGate gate;
    ASSERT_TRUE(gate.tryEnter(buffer(1)));
    /// The second buffer is next only after the first one left; until then, another worker must not enter, not even with it.
    EXPECT_FALSE(gate.tryEnter(buffer(2)));
    gate.leave();
    EXPECT_TRUE(gate.tryEnter(buffer(2)));
    gate.leave();
}

TEST_F(StreamOrderGateTest, LetsChunksOfASequenceNumberThroughBeforeTheNextSequenceNumber)
{
    StreamOrderGate gate;
    const auto firstChunk = buffer(1, 1, false);
    const auto lastChunk = buffer(1, 2, true);
    const auto nextSequenceNumber = buffer(2);

    EXPECT_FALSE(gate.tryEnter(lastChunk));
    ASSERT_TRUE(gate.tryEnter(firstChunk));
    gate.leave();
    /// (1, 1) is not the last chunk, so (1, 2) is next, not (2, 1).
    EXPECT_FALSE(gate.tryEnter(nextSequenceNumber));
    ASSERT_TRUE(gate.tryEnter(lastChunk));
    gate.leave();
    EXPECT_TRUE(gate.tryEnter(nextSequenceNumber));
    gate.leave();
}

/// Worker threads take the buffers from a shared queue in shuffled order and put a buffer that may not enter back, as the query engine
/// repeats its task. The buffers that pass the gate form the stream order.
TEST_F(StreamOrderGateTest, ConcurrentWorkersPassBuffersInStreamOrder)
{
    constexpr uint64_t NUMBER_OF_BUFFERS = 2000;
    constexpr size_t NUMBER_OF_THREADS = 8;
    std::vector<uint64_t> sequenceNumbers(NUMBER_OF_BUFFERS);
    std::ranges::generate(sequenceNumbers, [next = uint64_t{1}]() mutable { return next++; });
    std::ranges::shuffle(sequenceNumbers, std::mt19937{42}); /// NOLINT(cert-msc32-c,cert-msc51-cpp) fixed seed for a reproducible order

    std::mutex queueMutex;
    std::deque<uint64_t> queue(sequenceNumbers.begin(), sequenceNumbers.end());
    StreamOrderGate gate;
    std::vector<uint64_t> passed; /// Written only by the worker that holds the gate.

    std::vector<std::jthread> workers;
    for (size_t thread = 0; thread < NUMBER_OF_THREADS; ++thread)
    {
        workers.emplace_back(
            [&]
            {
                while (true)
                {
                    uint64_t sequenceNumber = 0;
                    {
                        const std::scoped_lock lock(queueMutex);
                        if (queue.empty())
                        {
                            return;
                        }
                        sequenceNumber = queue.front();
                        queue.pop_front();
                    }
                    const auto tupleBuffer = buffer(sequenceNumber);
                    if (gate.tryEnter(tupleBuffer))
                    {
                        passed.push_back(sequenceNumber);
                        gate.leave();
                    }
                    else
                    {
                        const std::scoped_lock lock(queueMutex);
                        queue.push_back(sequenceNumber);
                    }
                }
            });
    }
    workers.clear();

    ASSERT_EQ(passed.size(), NUMBER_OF_BUFFERS);
    EXPECT_TRUE(std::ranges::is_sorted(passed));
    EXPECT_EQ(passed.front(), 1);
    EXPECT_EQ(passed.back(), NUMBER_OF_BUFFERS);
}

}
}
