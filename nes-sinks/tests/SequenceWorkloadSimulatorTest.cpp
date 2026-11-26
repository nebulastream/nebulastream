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
#include <map>
#include <set>
#include <tuple>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>
#include <Util/Logger/Logger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <SequenceWorkloadSimulator.hpp>

namespace NES
{
namespace
{

struct SequenceState
{
    std::set<uint64_t> chunkNumbers;
    uint64_t lastChunks = 0;
    uint64_t lastChunkNumber = 0;
    uint64_t regularChunks = 0;
};

/// Origin -> SN -> chunks seen
using Observed = std::map<uint64_t, std::map<uint64_t, SequenceState>>;

void observe(Observed& observed, const SequencingMetadata& metadata, bool closing)
{
    auto& state = observed[metadata.originId.getRawValue()][metadata.sequenceNumber.getRawValue()];
    EXPECT_TRUE(state.chunkNumbers.insert(metadata.chunkNumber.getRawValue()).second)
        << "duplicate chunk " << metadata.chunkNumber << " for SN " << metadata.sequenceNumber;
    if (metadata.lastChunk)
    {
        ++state.lastChunks;
        state.lastChunkNumber = metadata.chunkNumber.getRawValue();
    }
    if (!closing)
    {
        ++state.regularChunks;
    }
    const auto expectedPredecessor = metadata.sequenceNumber == INITIAL_SEQ_NUMBER
        ? INVALID_SEQ_NUMBER
        : SequenceNumber(metadata.sequenceNumber.getRawValue() - 1);
    EXPECT_EQ(metadata.predecessor, expectedPredecessor);
}

}

class SequenceWorkloadSimulatorTest
    : public Testing::BaseUnitTest,
      public testing::WithParamInterface<std::tuple<uint64_t, uint64_t, uint64_t, size_t>>
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("SequenceWorkloadSimulatorTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup SequenceWorkloadSimulatorTest test class.");
    }

    void SetUp() override { BaseUnitTest::SetUp(); }
};

TEST_P(SequenceWorkloadSimulatorTest, ProducesCompleteSequences)
{
    const auto [origins, chunks, range, numberOfBuffers] = GetParam();
    SequenceWorkloadSimulator simulator(
        WorkloadSimulationConfiguration{.enabled = true, .numberOfOrigins = origins, .chunksPerSequence = chunks, .outOfOrderRange = range},
        42);

    Observed observed;
    /// Independently tracked low watermark per origin: highest SN up to which all SNs have their last chunk.
    std::map<uint64_t, uint64_t> lowWatermarks;
    for (size_t i = 0; i < numberOfBuffers; ++i)
    {
        const auto metadata = simulator.next();
        const auto origin = metadata.originId.getRawValue();
        ASSERT_GE(origin, 1);
        ASSERT_LE(origin, origins);
        auto& lwm = lowWatermarks[origin];
        ASSERT_GT(metadata.sequenceNumber.getRawValue(), lwm);
        ASSERT_LE(metadata.sequenceNumber.getRawValue(), lwm + range) << "SN outside of the out-of-order range";
        ASSERT_LE(metadata.chunkNumber.getRawValue(), chunks);
        ASSERT_EQ(metadata.lastChunk, metadata.chunkNumber.getRawValue() == chunks);
        observe(observed, metadata, false);
        while (observed[origin].contains(lwm + 1) && observed[origin][lwm + 1].lastChunks == 1)
        {
            ++lwm;
        }
    }

    for (const auto& metadata : simulator.finalize())
    {
        EXPECT_TRUE(metadata.lastChunk);
        observe(observed, metadata, true);
    }
    EXPECT_TRUE(simulator.finalize().empty()) << "Finalizing twice must not produce more closing buffers";

    size_t regularChunks = 0;
    for (const auto& [origin, sequences] : observed)
    {
        /// SNs are contiguous, starting at INITIAL
        ASSERT_EQ(sequences.begin()->first, SequenceNumber::INITIAL);
        ASSERT_EQ(sequences.rbegin()->first, sequences.size());
        for (const auto& [sequenceNumber, state] : sequences)
        {
            /// Exactly one last chunk, which has the highest chunk number, and chunk numbers are contiguous
            EXPECT_EQ(state.lastChunks, 1) << "origin " << origin << " SN " << sequenceNumber;
            EXPECT_EQ(state.lastChunkNumber, *state.chunkNumbers.rbegin());
            EXPECT_EQ(*state.chunkNumbers.begin(), ChunkNumber::INITIAL);
            EXPECT_EQ(state.chunkNumbers.size(), state.lastChunkNumber);
            EXPECT_LE(state.regularChunks, chunks);
            regularChunks += state.regularChunks;
        }
    }
    EXPECT_EQ(regularChunks, numberOfBuffers);
}

INSTANTIATE_TEST_SUITE_P(
    WorkloadParameters,
    SequenceWorkloadSimulatorTest,
    testing::Combine(
        testing::Values(1, 3), /// O
        testing::Values(1, 4), /// N
        testing::Values(1, 8), /// R
        testing::Values(1, 7, 1000)));

TEST_F(SequenceWorkloadSimulatorTest, DefaultParametersAreInOrder)
{
    SequenceWorkloadSimulator simulator(WorkloadSimulationConfiguration{.enabled = true}, 1);
    for (uint64_t sequenceNumber = SequenceNumber::INITIAL; sequenceNumber < 100; ++sequenceNumber)
    {
        const auto metadata = simulator.next();
        EXPECT_EQ(metadata.originId, OriginId(1));
        EXPECT_EQ(metadata.sequenceNumber, SequenceNumber(sequenceNumber));
        EXPECT_EQ(metadata.chunkNumber, INITIAL_CHUNK_NUMBER);
        EXPECT_TRUE(metadata.lastChunk);
    }
    EXPECT_TRUE(simulator.finalize().empty());
}

TEST_F(SequenceWorkloadSimulatorTest, ClosesIncompleteSequenceOnFinalize)
{
    /// N = 3, in order: buffers get (1,1) (1,2) (1,3,last) (2,1) -> SN 2 needs an empty closing chunk 2
    SequenceWorkloadSimulator simulator(WorkloadSimulationConfiguration{.enabled = true, .chunksPerSequence = 3}, 1);
    for (size_t i = 0; i < 4; ++i)
    {
        std::ignore = simulator.next();
    }
    const auto closing = simulator.finalize();
    ASSERT_EQ(closing.size(), 1);
    EXPECT_EQ(closing[0].sequenceNumber, SequenceNumber(2));
    EXPECT_EQ(closing[0].chunkNumber, ChunkNumber(2));
    EXPECT_TRUE(closing[0].lastChunk);
}

}
