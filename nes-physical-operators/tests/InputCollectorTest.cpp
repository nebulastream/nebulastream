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

#include <InputCollector.hpp>

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

namespace
{
constexpr uint64_t CAPACITY = 10;
constexpr uint32_t BUFFER_SIZE = 256;
constexpr std::chrono::microseconds MAX_DELAY{1000};
constexpr auto START = InputCollector::Clock::time_point{} + std::chrono::hours(1);
}

class InputCollectorTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("InputCollectorTest.log", LogLevel::LOG_DEBUG); }

    void TearDown() override
    {
        InputCollector::release();
        BaseUnitTest::TearDown();
    }

    /// A complete input of origin 1 covering `sequence`, with `tuples` tuples.
    [[nodiscard]] TupleBuffer input(const SequenceNumber::Underlying sequence, const uint64_t tuples) const
    {
        auto buffer = bufferManager->getBufferBlocking();
        buffer.setNumberOfTuples(tuples);
        buffer.setSequenceRange(SequenceNumber(sequence), 0);
        buffer.setChunkNumber(INITIAL_CHUNK_NUMBER);
        buffer.setLastChunk(true);
        buffer.setOriginId(OriginId(1));
        return buffer;
    }

    std::shared_ptr<BufferManager> bufferManager
        = BufferManager::create(1024UL * 1024, 0.5, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    InputCollector collector{CAPACITY, MAX_DELAY};
};

/// An input more than half full passes through while nothing is held.
TEST_F(InputCollectorTest, HalfFullInputPassesThrough)
{
    const auto unit = collector.collect(input(1, (CAPACITY / 2) + 1));
    EXPECT_FALSE(unit.held);
    EXPECT_FALSE(unit.repeat);
    EXPECT_EQ(unit.numberOfBuffers, 1U);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{1});
}

TEST_F(InputCollectorTest, SmallInputIsHeldAndArmsTheTimer)
{
    const auto unit = collector.collect(input(1, 2));
    EXPECT_TRUE(unit.held);
    EXPECT_TRUE(unit.repeat);
    EXPECT_LE(unit.repeatDelay, MAX_DELAY.count());
}

/// Adjacent inputs that fill the capacity together form one unit covering both sequence numbers,
/// with the later watermark and the earlier creation time.
TEST_F(InputCollectorTest, AdjacentInputsFillingTheCapacityFormOneUnit)
{
    auto first = input(1, 4);
    first.setWatermark(Timestamp(20));
    first.setCreationTimestampInMS(Timestamp(5));
    auto second = input(2, CAPACITY - 4);
    second.setWatermark(Timestamp(10));
    second.setCreationTimestampInMS(Timestamp(7));
    EXPECT_TRUE(collector.collect(first).held);
    const auto unit = collector.collect(second);
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.numberOfBuffers, 2U);
    EXPECT_EQ(unit.origin, OriginId::Underlying{1});
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{2});
    EXPECT_EQ(unit.rangeOffset, 1U);
    EXPECT_EQ(unit.watermark, Timestamp::Underlying{20});
    EXPECT_EQ(unit.creation, Timestamp::Underlying{5});
}

/// Runs of 8 and 4 tuples together exceed the capacity of 10, so the last input completes only the second run.
TEST_F(InputCollectorTest, RunsExceedingTheCapacityTogetherStaySeparate)
{
    EXPECT_TRUE(collector.collect(input(1, 4)).held);
    EXPECT_TRUE(collector.collect(input(2, 4)).held);
    EXPECT_TRUE(collector.collect(input(3, 4)).held);
    const auto unit = collector.collect(input(4, CAPACITY - 4));
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.numberOfBuffers, 2U);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{4});
    EXPECT_EQ(unit.rangeOffset, 1U);
}

TEST_F(InputCollectorTest, UnmergedHalfFullInputLeavesWhileOthersAreHeld)
{
    EXPECT_TRUE(collector.collect(input(1, 2)).held);
    const auto unit = collector.collect(input(3, (CAPACITY / 2) + 1));
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.numberOfBuffers, 1U);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{3});
}

/// Only the `collect` that armed the timer requests the repeat, even on the same thread and with another collector.
TEST_F(InputCollectorTest, OnlyTheCollectThatArmsTheTimerRepeats)
{
    EXPECT_TRUE(collector.collect(input(1, 2)).repeat);
    EXPECT_FALSE(collector.collect(input(3, 2)).repeat);
    InputCollector other{CAPACITY, MAX_DELAY};
    EXPECT_FALSE(other.collect(input(1, (CAPACITY / 2) + 1)).repeat);
}

/// Each repeat of the carrier takes the oldest expired run and re-arms the timer until nothing is held.
TEST_F(InputCollectorTest, CarrierRepeatTakesExpiredRunsUntilNothingIsHeld)
{
    const auto carrier = input(1, 2);
    EXPECT_TRUE(collector.collectAt(carrier, START).repeat);
    EXPECT_TRUE(collector.collectAt(input(3, 2), START + std::chrono::microseconds(1)).held);

    auto unit = collector.collectAt(carrier, START + MAX_DELAY);
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{1});
    EXPECT_TRUE(unit.repeat);
    EXPECT_EQ(unit.repeatDelay, 1);

    unit = collector.collectAt(carrier, START + MAX_DELAY + std::chrono::microseconds(1));
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{3});
    EXPECT_FALSE(unit.repeat);
}

TEST_F(InputCollectorTest, HeldBufferCapTakesTheLargestRun)
{
    EXPECT_TRUE(collector.collectAt(input(1, 1), START).held);
    EXPECT_TRUE(collector.collectAt(input(2, 1), START).held);
    /// Odd sequence numbers from 5 on adjoin no held run.
    SequenceNumber::Underlying sequence = 5;
    for (size_t held = 2; held < InputCollector::MAX_HELD_BUFFERS; ++held, sequence += 2)
    {
        ASSERT_TRUE(collector.collectAt(input(sequence, 1), START).held);
    }
    const auto unit = collector.collectAt(input(sequence, 1), START);
    EXPECT_FALSE(unit.held);
    EXPECT_EQ(unit.numberOfBuffers, 2U);
    EXPECT_EQ(unit.sequenceNumber, SequenceNumber::Underlying{2});
}

}
