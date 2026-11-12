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
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <InputFormatterTestUtil.hpp>
#include <InputFormatterValidationProvider.hpp>
#include <PipelineExecutionContext.hpp>

/// NOLINTBEGIN(readability-magic-numbers, bugprone-unchecked-optional-access)
namespace NES
{

namespace
{

/// Collects all emitted buffers (including empty ones) and re-queues repeated tasks
class CollectingPipelineExecutionContext final : public PipelineExecutionContext
{
public:
    CollectingPipelineExecutionContext(
        std::shared_ptr<BufferManager> bufferManager,
        const WorkerThreadId workerThreadId,
        std::mutex& resultMutex,
        std::vector<TupleBuffer>& results,
        std::function<void(const TupleBuffer&)> repeat)
        : bufferManager(std::move(bufferManager))
        , workerThreadId(workerThreadId)
        , resultMutex(resultMutex)
        , results(results)
        , repeat(std::move(repeat))
    {
    }

    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        const std::scoped_lock lock(resultMutex);
        results.emplace_back(buffer);
        return true;
    }

    void repeatTask(const TupleBuffer& buffer, std::chrono::milliseconds) override { repeat(buffer); }

    TupleBuffer allocateTupleBuffer() override { return bufferManager->getBufferBlocking(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return workerThreadId; }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return 1; }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return bufferManager; }

    [[nodiscard]] PipelineId getPipelineId() const override { return PipelineId(1); }

    [[nodiscard]] Epoch getCurrentEpoch() const override { return INITIAL_EPOCH; }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { return operatorHandlers; }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& handlers) override
    {
        operatorHandlers = handlers;
    }

private:
    std::shared_ptr<BufferManager> bufferManager;
    WorkerThreadId workerThreadId;
    std::mutex& resultMutex;
    std::vector<TupleBuffer>& results;
    std::function<void(const TupleBuffer&)> repeat;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> operatorHandlers;
};

struct ExpectedRecord
{
    uint64_t id;
    uint64_t value;
    SequenceNumber owner;
};

struct RawInputBuffer
{
    SequenceNumber sequenceNumber;
    std::string bytes;
    std::vector<std::string> barriers;
};

struct TestScenario
{
    std::vector<RawInputBuffer> inputBuffers;
    std::vector<ExpectedRecord> expectedRecords;
    /// barrier -> expected output sequence number (nullopt: the barrier must not be emitted)
    std::map<std::string, std::optional<SequenceNumber>> expectedBarriers;
};

constexpr uint64_t VALUE_FACTOR = 1000003;

/// Creates a CSV stream with 'numberOfRecords' records 'id,id*VALUE_FACTOR\n' and returns the stream and the start offset of each record
std::pair<std::string, std::vector<size_t>> createStream(const size_t numberOfRecords)
{
    std::string stream;
    std::vector<size_t> recordOffsets;
    for (uint64_t id = 0; id < numberOfRecords; ++id)
    {
        recordOffsets.push_back(stream.size());
        stream += fmt::format("{},{}\n", id, id * VALUE_FACTOR);
    }
    return {stream, recordOffsets};
}

/// Cuts the stream, starting at byte 'streamStartOffset' (recovery: > 0), into raw buffers of random sizes in [minSize, maxSize],
/// numbered from 'firstSequenceNumber'. Computes the expected owner of each record (the buffer containing its first byte) and the expected
/// output sequence number for barriers placed on every 'barrierEvery'th buffer.
TestScenario createScenario(
    const size_t numberOfRecords,
    const size_t streamStartOffset,
    const SequenceNumber::Underlying firstSequenceNumber,
    const size_t minSize,
    const size_t maxSize,
    const size_t barrierEvery,
    const uint64_t seed)
{
    const auto [fullStream, recordOffsets] = createStream(numberOfRecords);
    const std::string stream = fullStream.substr(streamStartOffset);

    std::mt19937_64 rng(seed);
    std::uniform_int_distribution<size_t> sizeDistribution(minSize, maxSize);
    TestScenario scenario;
    std::vector<size_t> bufferStarts;
    for (size_t offset = 0; offset < stream.size();)
    {
        const auto size = std::min(sizeDistribution(rng), stream.size() - offset);
        bufferStarts.push_back(offset);
        RawInputBuffer buffer{SequenceNumber(firstSequenceNumber + scenario.inputBuffers.size()), stream.substr(offset, size), {}};
        if (scenario.inputBuffers.size() % barrierEvery == barrierEvery - 1)
        {
            buffer.barriers.push_back(fmt::format("barrier-{}", buffer.sequenceNumber));
        }
        scenario.inputBuffers.push_back(std::move(buffer));
        offset += size;
    }
    const auto ownerOf = [&](const size_t offsetInStream)
    {
        const auto it = std::ranges::upper_bound(bufferStarts, offsetInStream);
        return scenario.inputBuffers.at(std::distance(bufferStarts.begin(), it) - 1).sequenceNumber;
    };

    /// Unless the stream starts with the initial sequence number, the formatter discards everything up to the first delimiter
    const size_t firstKeptOffset = (firstSequenceNumber == SequenceNumber::INITIAL) ? 0 : stream.find('\n') + 1;
    std::set<SequenceNumber> owners;
    for (uint64_t id = 0; id < numberOfRecords; ++id)
    {
        if (recordOffsets[id] < streamStartOffset or recordOffsets[id] - streamStartOffset < firstKeptOffset)
        {
            continue;
        }
        const auto owner = ownerOf(recordOffsets[id] - streamStartOffset);
        scenario.expectedRecords.push_back({id, id * VALUE_FACTOR, owner});
        owners.insert(owner);
    }

    /// A barrier travels with the output sequence number that owns the record containing the last byte of the barrier buffer. If the
    /// buffer ends on a delimiter, or that record is the discarded first record of a recovered stream, it travels with the next output
    /// sequence number after the buffer (or is not emitted at all, if there is none).
    std::map<uint64_t, SequenceNumber> ownerOfRecord;
    for (const auto& record : scenario.expectedRecords)
    {
        ownerOfRecord.emplace(record.id, record.owner);
    }
    for (size_t bufferIdx = 0; bufferIdx < scenario.inputBuffers.size(); ++bufferIdx)
    {
        const auto& buffer = scenario.inputBuffers[bufferIdx];
        const size_t offsetOfLastByte = bufferStarts[bufferIdx] + buffer.bytes.size() - 1;
        std::optional<SequenceNumber> expectedSequenceNumber;
        if (stream[offsetOfLastByte] != '\n')
        {
            const auto recordIt = std::ranges::upper_bound(recordOffsets, offsetOfLastByte + streamStartOffset);
            const auto recordId = static_cast<uint64_t>(std::distance(recordOffsets.begin(), recordIt) - 1);
            if (const auto ownerIt = ownerOfRecord.find(recordId); ownerIt != ownerOfRecord.end())
            {
                expectedSequenceNumber = ownerIt->second;
            }
        }
        if (not expectedSequenceNumber.has_value())
        {
            const auto successor = owners.upper_bound(buffer.sequenceNumber);
            expectedSequenceNumber = (successor == owners.end()) ? std::nullopt : std::optional(*successor);
        }
        for (const auto& barrier : buffer.barriers)
        {
            scenario.expectedBarriers[barrier] = expectedSequenceNumber;
        }
    }
    return scenario;
}

/// Runs the input formatter pipeline (raw scan -> emit) over the scenario's buffers on 'numberOfThreads' threads, in a shuffled order
std::vector<TupleBuffer> runFormatter(const TestScenario& scenario, const size_t numberOfThreads, const bool isCompiled, const uint64_t seed)
{
    using namespace InputFormatterTestUtil;
    constexpr size_t RAW_BUFFER_SIZE = 64;
    constexpr size_t FORMATTED_BUFFER_SIZE = 128; /// 8 tuples of two UINT64
    constexpr size_t NUMBER_OF_BUFFERS = 8192;
    const auto rawBufferManager = BufferManager::create(
        (NUMBER_OF_BUFFERS * RAW_BUFFER_SIZE) + UNPOOLED_MEMORY_BUDGET_IN_BYTES,
        static_cast<double>(UNPOOLED_MEMORY_BUDGET_IN_BYTES) / static_cast<double>((NUMBER_OF_BUFFERS * RAW_BUFFER_SIZE) + UNPOOLED_MEMORY_BUDGET_IN_BYTES),
        BUFFER_ALIGNMENT,
        RAW_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const auto formattedBufferManager = BufferManager::create(
        (NUMBER_OF_BUFFERS * FORMATTED_BUFFER_SIZE) + UNPOOLED_MEMORY_BUDGET_IN_BYTES,
        static_cast<double>(UNPOOLED_MEMORY_BUDGET_IN_BYTES)
            / static_cast<double>((NUMBER_OF_BUFFERS * FORMATTED_BUFFER_SIZE) + UNPOOLED_MEMORY_BUDGET_IN_BYTES),
        BUFFER_ALIGNMENT,
        FORMATTED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());

    std::deque<TupleBuffer> tasks;
    for (const auto& input : scenario.inputBuffers)
    {
        auto buffer = rawBufferManager->getBufferBlocking();
        INVARIANT(input.bytes.size() <= buffer.getBufferSize(), "raw buffer too small");
        copyStringDataToTupleBuffer(input.bytes, buffer);
        buffer.setSequenceNumber(input.sequenceNumber);
        /// The first buffer of a stream has no predecessor (also after a recovery)
        buffer.setPredecessor(
            input.sequenceNumber == scenario.inputBuffers.front().sequenceNumber ? INVALID<SequenceNumber>
                                                                                  : SequenceNumber(input.sequenceNumber.getRawValue() - 1));
        buffer.setChunkNumber(INITIAL<ChunkNumber>);
        buffer.setLastChunk(true);
        buffer.setOriginId(OriginId(1));
        buffer.setBarriers(input.barriers);
        tasks.push_back(buffer);
    }
    std::mt19937_64 rng(seed);
    std::ranges::shuffle(tasks, rng);

    const auto stage = createInputFormatter(
        InputFormatterValidationProvider::provide("CSV", {{"TUPLE_DELIMITER", "\n"}, {"FIELD_DELIMITER", ","}}).value(),
        createSchema({TestDataTypes::UINT64, TestDataTypes::UINT64}),
        MemoryLayoutType::ROW_LAYOUT,
        FORMATTED_BUFFER_SIZE,
        isCompiled);

    std::mutex taskMutex;
    size_t outstandingTasks = tasks.size();
    std::mutex resultMutex;
    std::vector<TupleBuffer> results;
    const auto requeue = [&](const TupleBuffer& buffer)
    {
        const std::scoped_lock lock(taskMutex);
        tasks.push_back(buffer);
        ++outstandingTasks;
    };

    {
        CollectingPipelineExecutionContext startContext(formattedBufferManager, WorkerThreadId(0), resultMutex, results, requeue);
        stage->start(startContext);
    }
    {
        std::vector<std::jthread> workers;
        for (size_t threadIdx = 0; threadIdx < numberOfThreads; ++threadIdx)
        {
            workers.emplace_back(
                [&, threadIdx]
                {
                    CollectingPipelineExecutionContext pec(formattedBufferManager, WorkerThreadId(threadIdx), resultMutex, results, requeue);
                    while (true)
                    {
                        std::optional<TupleBuffer> task;
                        {
                            const std::scoped_lock lock(taskMutex);
                            if (outstandingTasks == 0)
                            {
                                return;
                            }
                            if (not tasks.empty())
                            {
                                task = tasks.front();
                                tasks.pop_front();
                            }
                        }
                        if (not task.has_value())
                        {
                            std::this_thread::yield();
                            continue;
                        }
                        stage->execute(*task, pec);
                        const std::scoped_lock lock(taskMutex);
                        --outstandingTasks;
                    }
                });
        }
    }
    CollectingPipelineExecutionContext stopContext(formattedBufferManager, WorkerThreadId(0), resultMutex, results, requeue);
    stage->stop(stopContext);

    /// Copy the results, so that the buffer managers can be released
    return results;
}

/// Validates the properties that fault-tolerant progress tracking relies on
void validateOutput(const TestScenario& scenario, const std::vector<TupleBuffer>& output)
{
    struct SequenceInfo
    {
        std::set<ChunkNumber::Underlying> chunkNumbers;
        std::vector<ChunkNumber::Underlying> lastChunkNumbers;
        std::set<SequenceNumber::Underlying> predecessors;
    };
    std::map<SequenceNumber::Underlying, SequenceInfo> sequences;
    std::map<uint64_t, std::vector<std::pair<uint64_t, SequenceNumber>>> actualRecords;
    std::map<std::string, std::vector<SequenceNumber>> actualBarriers;

    for (const auto& buffer : output)
    {
        auto& info = sequences[buffer.getSequenceNumber().getRawValue()];
        EXPECT_TRUE(info.chunkNumbers.insert(buffer.getChunkNumber().getRawValue()).second)
            << "Duplicate chunk number " << buffer.getChunkNumber() << " for sequence number " << buffer.getSequenceNumber() << ": "
            << [&]
        {
            std::string chunks;
            for (const auto& other : output)
            {
                if (other.getSequenceNumber() == buffer.getSequenceNumber())
                {
                    chunks += fmt::format(
                        "(chunk {}, last {}, tuples {}, pred {}) ",
                        other.getChunkNumber(),
                        other.isLastChunk(),
                        other.getNumberOfTuples(),
                        other.getPredecessor());
                }
            }
            return chunks;
        }();
        if (buffer.isLastChunk())
        {
            info.lastChunkNumbers.push_back(buffer.getChunkNumber().getRawValue());
        }
        info.predecessors.insert(buffer.getPredecessor().getRawValue());

        const auto* const tuples = buffer.getAvailableMemoryArea<uint64_t>().data();
        for (size_t tupleIdx = 0; tupleIdx < buffer.getNumberOfTuples(); ++tupleIdx)
        {
            actualRecords[tuples[2 * tupleIdx]].emplace_back(tuples[(2 * tupleIdx) + 1], buffer.getSequenceNumber());
        }
        for (const auto& barrier : buffer.getBarriers())
        {
            actualBarriers[barrier].push_back(buffer.getSequenceNumber());
        }
    }

    /// Every sequence number has exactly one last chunk, on its highest chunk number, and its chunk numbers are 1..n
    for (const auto& [sequenceNumber, info] : sequences)
    {
        ASSERT_EQ(info.lastChunkNumbers.size(), 1) << "Sequence number " << sequenceNumber << " must have exactly one last chunk";
        EXPECT_EQ(info.lastChunkNumbers.front(), *info.chunkNumbers.rbegin())
            << "The last chunk of sequence number " << sequenceNumber << " must have the highest chunk number";
        EXPECT_EQ(*info.chunkNumbers.begin(), ChunkNumber::INITIAL);
        EXPECT_EQ(info.chunkNumbers.size(), *info.chunkNumbers.rbegin() - ChunkNumber::INITIAL + 1)
            << "Chunk numbers of sequence number " << sequenceNumber << " must be contiguous";
        EXPECT_EQ(info.predecessors.size(), 1) << "All chunks of sequence number " << sequenceNumber << " must have the same predecessor";
    }

    /// The predecessors form a chain over exactly the sequence numbers that own records, starting with predecessor 0
    std::set<SequenceNumber::Underlying> expectedSequenceNumbers;
    for (const auto& record : scenario.expectedRecords)
    {
        expectedSequenceNumbers.insert(record.owner.getRawValue());
    }
    std::set<SequenceNumber::Underlying> actualSequenceNumbers;
    for (const auto& [sequenceNumber, _] : sequences)
    {
        actualSequenceNumbers.insert(sequenceNumber);
    }
    EXPECT_EQ(actualSequenceNumbers, expectedSequenceNumbers);
    SequenceNumber::Underlying expectedPredecessor = SequenceNumber::INVALID;
    for (const auto& [sequenceNumber, info] : sequences)
    {
        EXPECT_EQ(*info.predecessors.begin(), expectedPredecessor) << "Wrong predecessor for sequence number " << sequenceNumber;
        expectedPredecessor = sequenceNumber;
    }

    /// Every expected tuple appears exactly once, with the sequence number of the buffer that its record started in, and nothing else
    for (const auto& expected : scenario.expectedRecords)
    {
        const auto it = actualRecords.find(expected.id);
        ASSERT_NE(it, actualRecords.end()) << "Missing tuple " << expected.id;
        ASSERT_EQ(it->second.size(), 1) << "Tuple " << expected.id << " was emitted " << it->second.size() << " times";
        EXPECT_EQ(it->second.front().first, expected.value);
        EXPECT_EQ(it->second.front().second, expected.owner) << "Tuple " << expected.id << " has the wrong sequence number";
    }
    EXPECT_EQ(actualRecords.size(), scenario.expectedRecords.size()) << "Unexpected tuples in the output";

    /// Barriers travel with the expected output sequence number (see 'createScenario'), exactly once
    for (const auto& [barrier, expectedSequenceNumber] : scenario.expectedBarriers)
    {
        const auto it = actualBarriers.find(barrier);
        if (not expectedSequenceNumber.has_value())
        {
            EXPECT_EQ(it, actualBarriers.end()) << "Barrier " << barrier << " has no successor output and must not be emitted";
            continue;
        }
        ASSERT_NE(it, actualBarriers.end()) << "Missing barrier " << barrier;
        ASSERT_EQ(it->second.size(), 1) << "Barrier " << barrier << " was emitted " << it->second.size() << " times";
        EXPECT_EQ(it->second.front(), *expectedSequenceNumber) << "Barrier " << barrier << " has the wrong sequence number";
    }
}

}

struct OutputSequencingTestParams
{
    std::string name;
    size_t streamStartOffset;
    SequenceNumber::Underlying firstSequenceNumber;
    size_t minBufferSize;
    size_t maxBufferSize;
    size_t numberOfThreads;
    bool isCompiled;
};

class OutputSequencingTest : public Testing::BaseUnitTest, public testing::WithParamInterface<OutputSequencingTestParams>
{
public:
    static void SetUpTestCase()
    {
        Logger::setupLogging("OutputSequencingTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup OutputSequencingTest test class.");
    }

    void SetUp() override { BaseUnitTest::SetUp(); }

    void TearDown() override { BaseUnitTest::TearDown(); }
};

TEST_P(OutputSequencingTest, outputSequenceIsConsistent)
{
    const auto& params = GetParam();
    constexpr size_t NUMBER_OF_RECORDS = 150;
    constexpr size_t BARRIER_EVERY = 3;
    for (uint64_t seed = 0; seed < 5; ++seed)
    {
        SCOPED_TRACE(fmt::format("seed {}", seed));
        const auto scenario = createScenario(
            NUMBER_OF_RECORDS,
            params.streamStartOffset,
            params.firstSequenceNumber,
            params.minBufferSize,
            params.maxBufferSize,
            BARRIER_EVERY,
            seed);
        const auto output = runFormatter(scenario, params.numberOfThreads, params.isCompiled, seed);
        validateOutput(scenario, output);
        if (HasFatalFailure() or HasNonfatalFailure())
        {
            return;
        }
    }
}

/// Recovery offsets: offsets 100 and 101 lie in the middle of record 10, offset 94 is exactly the start of record 10
INSTANTIATE_TEST_SUITE_P(
    OutputSequencing,
    OutputSequencingTest,
    testing::Values(
        OutputSequencingTestParams{"RegularSingleThread", 0, SequenceNumber::INITIAL, 5, 40, 1, false},
        OutputSequencingTestParams{"RegularMultiThread", 0, SequenceNumber::INITIAL, 5, 40, 4, false},
        OutputSequencingTestParams{"RegularTinyBuffers", 0, SequenceNumber::INITIAL, 1, 6, 4, false},
        OutputSequencingTestParams{"RecoveryMidRecord", 100, 728, 5, 40, 4, false},
        OutputSequencingTestParams{"RecoveryAtRecordBoundary", 94, 728, 5, 40, 4, false},
        OutputSequencingTestParams{"RecoveryTinyBuffersNoRecordStartInFirstBuffers", 101, 1500, 1, 4, 4, false},
        OutputSequencingTestParams{"RegularCompiled", 0, SequenceNumber::INITIAL, 5, 40, 4, true},
        OutputSequencingTestParams{"RecoveryCompiled", 100, 728, 3, 30, 4, true}),
    [](const testing::TestParamInfo<OutputSequencingTestParams>& info) { return info.param.name; });

}
/// NOLINTEND(readability-magic-numbers, bugprone-unchecked-optional-access)
