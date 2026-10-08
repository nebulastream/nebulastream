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

#include <RangeCoalescer.hpp>

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception> /// NOLINT(misc-include-cleaner): rapidcheck uses std::exception_ptr without including it
#include <iterator>
#include <memory>
#include <mutex>
#include <random>
#include <ranges>
#include <span>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include <rapidcheck.h>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <nautilus/Engine.hpp>
#include <rapidcheck/gtest.h>
#include <BaseUnitTest.hpp>
#include <CoalescingEmitOperatorHandler.hpp>
#include <CompilationContext.hpp>
#include <DataStructureTestUtils.hpp>
#include <ErrorHandling.hpp>
#include <RecordingPipelineContext.hpp>

namespace NES
{
using namespace std::chrono_literals;

namespace
{
using Clock = RangeCoalescer::Clock;

/// Small, so the full and half-full rules need few tuples.
constexpr uint64_t CAPACITY = 10;
constexpr uint64_t TUPLE_SIZE = sizeof(uint64_t);
constexpr uint32_t BUFFER_SIZE = 256;
constexpr std::chrono::microseconds MAX_DELAY{1000};
constexpr std::chrono::microseconds CONCURRENT_MAX_DELAY{5000};
constexpr size_t MAX_HELD_RUNS = 64;
constexpr auto START = Clock::time_point{} + 1h;

/// The logger can be set up only once per process, and each case of a property test runs the fixture's `SetUp` again.
void ensureLoggingSetup()
{
    static std::once_flag flag;
    std::call_once(flag, [] { Logger::setupLogging("RangeCoalescerTest.log", LogLevel::LOG_DEBUG); });
}

/// Appends the keys of the source to those of the target.
void appendKeys(TupleBuffer& target, const TupleBuffer& source)
{
    const auto targetTuples = target.getNumberOfTuples();
    std::memcpy(
        target.getAvailableMemoryArea<uint8_t>().data() + (targetTuples * TUPLE_SIZE),
        source.getAvailableMemoryArea<uint8_t>().data(),
        source.getNumberOfTuples() * TUPLE_SIZE);
    target.setNumberOfTuples(targetTuples + source.getNumberOfTuples());
}

/// The key of the tuple at `index` of the output for the range ending at `last`, unique across the outputs of an origin.
uint64_t keyOf(const SequenceNumber::Underlying last, const uint64_t index)
{
    return (last * CAPACITY) + index;
}

std::vector<uint64_t> keysIn(const TupleBuffer& buffer)
{
    return buffer.getAvailableMemoryArea<uint64_t>().first(buffer.getNumberOfTuples()) | std::ranges::to<std::vector>();
}

/// The first and last sequence number and the number of tuples of an emitted buffer.
using Range = std::tuple<SequenceNumber::Underlying, SequenceNumber::Underlying, uint64_t>;

/// Returns why the emitted buffers of `origin` do not cover its first `numberOfSequences` input ranges exactly once,
/// keeping all `totalTuples` tuples and the maximum watermark of what they cover, or an empty string if they do.
std::string coverViolation(
    const std::vector<TupleBuffer>& emitted,
    const OriginId origin,
    const SequenceNumber::Underlying numberOfSequences,
    const uint64_t totalTuples)
{
    auto ranges = emitted | std::views::filter([origin](const TupleBuffer& buffer) { return buffer.getOriginId() == origin; })
        | std::views::transform(
                      [](const TupleBuffer& buffer)
                      {
                          const auto last = buffer.getSequenceNumber().getRawValue();
                          return std::tuple{last - buffer.getSequenceRangeOffset(), last, &buffer};
                      })
        | std::ranges::to<std::vector>();
    std::ranges::sort(ranges);
    SequenceNumber::Underlying expectedFirst = SequenceNumber::INITIAL;
    uint64_t emittedTuples = 0;
    std::vector<uint64_t> keys;
    for (const auto& [first, last, buffer] : ranges)
    {
        if (first != expectedFirst)
        {
            return fmt::format("origin {}: range [{}, {}] follows the range ending at {}", origin, first, last, expectedFirst - 1);
        }
        if (buffer->getWatermark() != Timestamp(last) || buffer->getNumberOfTuples() > CAPACITY
            || buffer->getChunkNumber() != INITIAL_CHUNK_NUMBER || !buffer->isLastChunk())
        {
            return fmt::format("origin {}: range [{}, {}] has a wrong watermark, tuple count or chunk", origin, first, last);
        }
        emittedTuples += buffer->getNumberOfTuples();
        std::ranges::copy(keysIn(*buffer), std::back_inserter(keys));
        expectedFirst = last + 1;
    }
    if (expectedFirst != SequenceNumber::INITIAL + numberOfSequences)
    {
        return fmt::format("origin {}: the ranges end at {}, not {}", origin, expectedFirst - 1, numberOfSequences);
    }
    if (emittedTuples != totalTuples)
    {
        return fmt::format("origin {}: {} tuples were emitted, not {}", origin, emittedTuples, totalTuples);
    }
    std::ranges::sort(keys);
    if (std::ranges::adjacent_find(keys) != keys.end())
    {
        return fmt::format("origin {}: a tuple was emitted twice", origin);
    }
    return "";
}
}

class RangeCoalescerTest : public Testing::BaseUnitTest
{
public:
    void SetUp() override
    {
        ensureLoggingSetup();
        BaseUnitTest::SetUp();
    }

    /// The complete output of the input range [first, last] of `origin`.
    ///NOLINTBEGIN(fuchsia-default-arguments-declarations)
    [[nodiscard]] TupleBuffer output(
        const SequenceNumber::Underlying first,
        const SequenceNumber::Underlying last,
        const uint64_t tuples,
        const OriginId origin = OriginId(1),
        const Timestamp watermark = Timestamp(0),
        const Timestamp creation = Timestamp(0)) const
    {
        auto buffer = bufferManager->getBufferBlocking();
        for (uint64_t i = 0; i < tuples; ++i)
        {
            const auto key = keyOf(last, i);
            std::memcpy(buffer.getAvailableMemoryArea<uint8_t>().data() + (i * TUPLE_SIZE), &key, TUPLE_SIZE);
        }
        buffer.setNumberOfTuples(tuples);
        buffer.setSequenceRange(SequenceNumber(last), static_cast<uint32_t>(last - first));
        buffer.setOriginId(origin);
        buffer.setWatermark(watermark);
        buffer.setCreationTimestampInMS(creation);
        return buffer;
    }

    void offer(const SequenceNumber::Underlying sequence, const uint64_t tuples, const Clock::time_point now = START)
    {
        coalescer.offer(output(sequence, sequence, tuples), pec, now);
    }

    ///NOLINTEND(fuchsia-default-arguments-declarations)

    [[nodiscard]] std::vector<TupleBuffer> emitted() const { return *recording->emitted.rlock(); }

    [[nodiscard]] std::vector<PipelineRecording::ScheduledCallback> callbacks() const { return *recording->callbacks.rlock(); }

    /// The ranges of the emitted buffers, each of which must be one complete chunk.
    [[nodiscard]] std::vector<Range> emittedRanges() const
    {
        std::vector<Range> ranges;
        for (const auto& buffer : emitted())
        {
            EXPECT_EQ(buffer.getChunkNumber(), INITIAL_CHUNK_NUMBER);
            EXPECT_TRUE(buffer.isLastChunk());
            const auto last = buffer.getSequenceNumber().getRawValue();
            ranges.emplace_back(last - buffer.getSequenceRangeOffset(), last, buffer.getNumberOfTuples());
        }
        return ranges;
    }

    void expectRanges(const std::vector<Range>& expected) const { EXPECT_EQ(emittedRanges(), expected); }

    /// Asserts that the emitted buffer at `index` covers [first, last] with `tuples` tuples as one complete chunk.
    void expectRange(
        const size_t index, const SequenceNumber::Underlying first, const SequenceNumber::Underlying last, const uint64_t tuples) const
    {
        const auto ranges = emittedRanges();
        ASSERT_LT(index, ranges.size());
        EXPECT_EQ(ranges[index], Range(first, last, tuples));
    }

    /// Runs the timer of `coalescer` at `now` in place of the callbacks scheduled so far.
    void fireTimer(const Clock::time_point now)
    {
        recording->callbacks.wlock()->clear();
        coalescer.onTimer(pec, now);
    }

    /// Enough pooled buffers for the concurrent test to keep every output it emits.
    std::shared_ptr<BufferManager> bufferManager
        = BufferManager::create(64UL * 1024 * 1024, 0.5, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    std::shared_ptr<PipelineRecording> recording = std::make_shared<PipelineRecording>();
    RecordingPipelineContext pec{recording, bufferManager};

    /// The merge of `coalescer`, which a test can replace.
    RangeCoalescer::Merge merge = appendKeys;
    RangeCoalescer coalescer{
        CAPACITY, MAX_DELAY, MAX_HELD_RUNS, [this](TupleBuffer& target, const TupleBuffer& source) { merge(target, source); }};
};

TEST_F(RangeCoalescerTest, OutputBridgesTheGapBetweenTwoRuns)
{
    offer(1, 1);
    offer(3, 1);
    offer(2, 1);
    expectRanges({});
    coalescer.flushAll(pec);
    expectRanges({{1, 3, 3}});
}

TEST_F(RangeCoalescerTest, FullRunLeavesAtOnce)
{
    offer(1, 5);
    offer(2, 5);
    expectRanges({{1, 2, CAPACITY}});
}

TEST_F(RangeCoalescerTest, FullerSideLeavesWhenAMergeDoesNotFit)
{
    offer(1, 4);
    offer(2, 5);
    expectRanges({});
    offer(3, 3);
    expectRanges({{1, 2, 9}});
    coalescer.flushAll(pec);
    expectRanges({{1, 2, 9}, {3, 3, 3}});
}

TEST_F(RangeCoalescerTest, EmptierNeighbourKeepsCollecting)
{
    offer(2, 3);
    offer(1, 4);
    offer(3, 5);
    /// [1, 2] holds 7 tuples, so the 5 of range 3 do not fit, and they are the emptier side.
    expectRanges({{1, 2, 7}});
    offer(4, 5);
    expectRanges({{1, 2, 7}, {3, 4, 10}});
}

TEST_F(RangeCoalescerTest, FullerOutputLeavesAndItsNeighbourKeepsCollecting)
{
    offer(1, 1);
    offer(2, 3);
    offer(3, 7);
    expectRanges({{3, 3, 7}});
    coalescer.flushAll(pec);
    expectRanges({{3, 3, 7}, {1, 2, 4}});
}

TEST_F(RangeCoalescerTest, FullerRightNeighbourLeavesWhenAMergeDoesNotFit)
{
    offer(2, 3);
    offer(3, 4);
    offer(1, 4);
    expectRanges({{2, 3, 7}});
    coalescer.flushAll(pec);
    expectRanges({{2, 3, 7}, {1, 1, 4}});
}

TEST_F(RangeCoalescerTest, UnmergedOutputMoreThanHalfFullLeavesWithItsNeighbour)
{
    offer(1, 0);
    offer(2, 6);
    expectRanges({});
    offer(3, 6);
    expectRanges({{1, 2, 6}, {3, 3, 6}});
    coalescer.flushAll(pec);
    expectRanges({{1, 2, 6}, {3, 3, 6}});
}

TEST_F(RangeCoalescerTest, OutputMoreThanHalfFullMergesWithAHeldNeighbour)
{
    offer(1, 3);
    offer(2, 6);
    expectRanges({});
    coalescer.flushAll(pec);
    expectRanges({{1, 2, 9}});
}

TEST_F(RangeCoalescerTest, ConsecutiveOutputsMergeIntoOneRange)
{
    offer(1, 2);
    offer(2, 2);
    offer(3, 2);
    EXPECT_TRUE(emitted().empty());

    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 3, 6);
    auto keys = keysIn(emitted()[0]);
    std::ranges::sort(keys);
    EXPECT_EQ(keys, (std::vector{keyOf(1, 0), keyOf(1, 1), keyOf(2, 0), keyOf(2, 1), keyOf(3, 0), keyOf(3, 1)}));
}

TEST_F(RangeCoalescerTest, LoneOutputMoreThanHalfFullPassesThrough)
{
    offer(1, 6);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 1, 6);
    EXPECT_TRUE(callbacks().empty());
}

TEST_F(RangeCoalescerTest, OnlyOutputsMoreThanHalfFullLeaveAtOnceAndOnlyWhileNothingIsHeld)
{
    EXPECT_TRUE(coalescer.leavesAtOnce(output(3, 3, 6)));
    EXPECT_FALSE(coalescer.leavesAtOnce(output(3, 3, 5)));
    offer(1, 1);
    EXPECT_FALSE(coalescer.leavesAtOnce(output(3, 3, 6)));
    fireTimer(START + MAX_DELAY);
    EXPECT_TRUE(coalescer.leavesAtOnce(output(3, 3, 6)));
}

TEST_F(RangeCoalescerTest, EmptyOutputsOnlyExtendTheRange)
{
    size_t merges = 0;
    merge = [&merges](TupleBuffer& target, const TupleBuffer& source)
    {
        ++merges;
        appendKeys(target, source);
    };
    offer(1, 0);
    offer(2, 3);
    offer(3, 0);
    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 3, 3);
    auto keys = keysIn(emitted()[0]);
    std::ranges::sort(keys);
    EXPECT_EQ(keys, (std::vector{keyOf(2, 0), keyOf(2, 1), keyOf(2, 2)}));
    EXPECT_EQ(merges, 0);
}

TEST_F(RangeCoalescerTest, MergedRunCarriesTheMaximumWatermarkAndTheMinimumCreationTime)
{
    coalescer.offer(output(1, 1, 1, OriginId(1), Timestamp(5), Timestamp(7)), pec, START);
    coalescer.offer(output(2, 2, 1, OriginId(1), Timestamp(9), Timestamp(2)), pec, START);
    coalescer.offer(output(3, 3, 1, OriginId(1), Timestamp(3), Timestamp(4)), pec, START);
    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 1);
    EXPECT_EQ(emitted()[0].getWatermark(), Timestamp(9));
    EXPECT_EQ(emitted()[0].getCreationTimestampInMS(), Timestamp(2));
}

/// The end-of-stream buffer of a source merges with outputs that carry no watermark yet, in both orders of arrival.
TEST_F(RangeCoalescerTest, OutputsWithoutWatermarkTakeTheEndOfStreamWatermark)
{
    constexpr Timestamp none{Timestamp::INVALID_VALUE};
    constexpr Timestamp endOfStream{Timestamp::INFINITE_VALUE};
    coalescer.offer(output(1, 1, 1, OriginId(1), none), pec, START);
    coalescer.offer(output(2, 2, 0, OriginId(1), endOfStream), pec, START);
    coalescer.offer(output(2, 2, 0, OriginId(2), endOfStream), pec, START);
    coalescer.offer(output(1, 1, 1, OriginId(2), none), pec, START);
    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 2);
    EXPECT_EQ(emitted()[0].getWatermark(), endOfStream);
    EXPECT_EQ(emitted()[1].getWatermark(), endOfStream);
}

TEST_F(RangeCoalescerTest, RunsLeaveAtTheirDeadlineAndTheTimerStopsOnceNothingIsHeld)
{
    offer(1, 1);
    offer(2, 1);
    offer(4, 1, START + (MAX_DELAY / 2));

    fireTimer(START + MAX_DELAY - 1us);
    EXPECT_TRUE(emitted().empty());
    fireTimer(START + MAX_DELAY);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 2, 2);
    fireTimer(START + (MAX_DELAY / 2) + MAX_DELAY);
    ASSERT_EQ(emitted().size(), 2);
    expectRange(1, 4, 4, 1);
    EXPECT_TRUE(callbacks().empty());
}

TEST_F(RangeCoalescerTest, MergedRunKeepsTheDeadlineOfItsOldestMember)
{
    offer(1, 1);
    offer(2, 1, START + (MAX_DELAY / 2));
    fireTimer(START + MAX_DELAY);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 2, 2);
}

TEST_F(RangeCoalescerTest, OfferReleasesExpiredRunsOfItsOrigin)
{
    offer(1, 1);
    offer(5, 1, START + MAX_DELAY);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 1, 1);
}

TEST_F(RangeCoalescerTest, TimerIsArmedOnceWhileRunsAreHeld)
{
    offer(1, 1);
    offer(2, 1);
    offer(5, 1);
    ASSERT_EQ(callbacks().size(), 1);
    EXPECT_EQ(callbacks()[0].delay, MAX_DELAY);
}

TEST_F(RangeCoalescerTest, TimerRearmsForTheEarliestRemainingDeadline)
{
    offer(1, 1);
    fireTimer(START + (MAX_DELAY / 4));
    EXPECT_TRUE(emitted().empty());
    ASSERT_EQ(callbacks().size(), 1);
    EXPECT_EQ(callbacks()[0].delay, MAX_DELAY - (MAX_DELAY / 4));
}

/// The oldest run leaves inside a merged output that filled up, so the timer must wait for the next run's deadline.
TEST_F(RangeCoalescerTest, FullMergeRefreshesTheEarliestDeadline)
{
    offer(1, 1, START - (MAX_DELAY / 2));
    offer(3, 1);
    offer(2, CAPACITY - 1);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 2, CAPACITY);
    fireTimer(START);
    ASSERT_EQ(callbacks().size(), 1);
    EXPECT_EQ(callbacks()[0].delay, MAX_DELAY);
}

TEST_F(RangeCoalescerTest, HeldRunsBeyondTheCapLeaveLowestFirst)
{
    RangeCoalescer capped{CAPACITY, MAX_DELAY, 2, appendKeys};
    capped.offer(output(1, 1, 1), pec, START);
    capped.offer(output(3, 3, 1), pec, START);
    EXPECT_TRUE(emitted().empty());
    capped.offer(output(5, 5, 1), pec, START);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 1, 1);
}

TEST_F(RangeCoalescerTest, FlushAllEmitsEverythingWithoutScheduling)
{
    offer(1, 1);
    offer(3, 1);
    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 2);
    EXPECT_EQ(callbacks().size(), 1);
    coalescer.flushAll(pec);
    EXPECT_EQ(emitted().size(), 2);
    EXPECT_EQ(callbacks().size(), 1);
}

/// A merge that throws, as when no child buffer can be allocated for variable sized data, leaves the held run intact.
TEST_F(RangeCoalescerTest, FailedMergeKeepsTheHeldRun)
{
    offer(1, 2);
    merge = [](TupleBuffer&, const TupleBuffer&) { throw CannotAllocateBuffer("merge failed"); };
    ASSERT_EXCEPTION_ERRORCODE(offer(2, 1), ErrorCode::CannotAllocateBuffer);
    coalescer.flushAll(pec);
    ASSERT_EQ(emitted().size(), 1);
    expectRange(0, 1, 1, 2);
    EXPECT_EQ(keysIn(emitted()[0]), (std::vector<uint64_t>{keyOf(1, 0), keyOf(1, 1)}));
}

/// The emitted buffers cover every input range exactly once, whatever the widths, tuple counts, origins and order of the inputs.
RC_GTEST_FIXTURE_PROP(RangeCoalescerTest, OutputsCoverEveryInputRangeExactlyOnce, ())
{
    struct Input
    {
        OriginId origin;
        SequenceNumber::Underlying first;
        SequenceNumber::Underlying last;
        uint64_t tuples;
    };

    const auto numberOfOrigins = *rc::gen::inRange<OriginId::Underlying>(1, 4);
    std::vector<Input> inputs;
    std::vector<std::pair<SequenceNumber::Underlying, uint64_t>> sequencesAndTuples(numberOfOrigins);
    for (OriginId::Underlying origin = 1; origin <= numberOfOrigins; ++origin)
    {
        auto& [numberOfSequences, totalTuples] = sequencesAndTuples[origin - 1];
        for (const auto width :
             *rc::gen::container<std::vector<SequenceNumber::Underlying>>(rc::gen::inRange<SequenceNumber::Underlying>(1, 6)))
        {
            const auto tuples = *rc::gen::inRange<uint64_t>(0, CAPACITY + 1);
            const auto first = SequenceNumber::INITIAL + numberOfSequences;
            inputs.push_back({.origin = OriginId(origin), .first = first, .last = first + width - 1, .tuples = tuples});
            numberOfSequences += width;
            totalTuples += tuples;
        }
    }
    const auto order = *rc::gen::container<std::vector<uint32_t>>(inputs.size(), rc::gen::arbitrary<uint32_t>());
    auto indices = std::views::iota(size_t{0}, inputs.size()) | std::ranges::to<std::vector>();
    std::ranges::sort(indices, {}, [&order](const size_t index) { return order[index]; });

    for (const auto index : indices)
    {
        const auto& input = inputs[index];
        coalescer.offer(output(input.first, input.last, input.tuples, input.origin, Timestamp(input.last)), pec, START);
    }
    coalescer.flushAll(pec);
    for (OriginId::Underlying origin = 1; origin <= numberOfOrigins; ++origin)
    {
        const auto& [numberOfSequences, totalTuples] = sequencesAndTuples[origin - 1];
        RC_ASSERT(coverViolation(emitted(), OriginId(origin), numberOfSequences, totalTuples) == "");
    }
}

/// Outputs pass through a compiled coalescing emit handler from several threads while only due pipeline callbacks flush,
/// so a lost wakeup leaves runs missing from the cover.
TEST_F(RangeCoalescerTest, ConcurrentOutputsDrainThroughTheTimerAlone)
{
    constexpr SequenceNumber::Underlying numberOfSequences = 20000;
    constexpr size_t numberOfThreads = 4;
    const auto schema = Schema<QualifiedUnboundField, Ordered>{QualifiedUnboundField{Identifier::parse("KEY"), DataType::Type::UINT64}};
    CoalescingEmitOperatorHandler handler{
        LowerSchemaProvider::lowerSchema(CAPACITY * TUPLE_SIZE, schema, MemoryLayoutType::ROW_LAYOUT), CONCURRENT_MAX_DELAY, MAX_HELD_RUNS};
    const auto engine = TestUtils::makeEngine(TestUtils::EngineMode::Compiler);
    auto module = engine.createModule();
    CompilationContext compilationContext{module};
    handler.setup(compilationContext, pec);
    auto compiledModule = module.compile();
    compilationContext.resolveAfterCompilation(compiledModule);

    /// Mostly outputs of at most two tuples, so that they merge, and every seventh up to a full one.
    std::mt19937_64 random{42}; /// NOLINT(bugprone-random-generator-seed) a fixed seed reproduces failures with the same standard library
    std::uniform_int_distribution<uint64_t> tuplesPerOutput(0, CAPACITY);
    std::vector<std::pair<SequenceNumber::Underlying, uint64_t>> outputs;
    uint64_t totalTuples = 0;
    for (SequenceNumber::Underlying sequence = SequenceNumber::INITIAL; sequence < SequenceNumber::INITIAL + numberOfSequences; ++sequence)
    {
        const auto tuples = tuplesPerOutput(random) % (sequence % 7 == 0 ? CAPACITY + 1 : 3);
        outputs.emplace_back(sequence, tuples);
        totalTuples += tuples;
    }
    /// Shuffled in windows, so that ranges both merge and leave gaps.
    constexpr size_t windowSize = 64;
    for (size_t start = 0; start < outputs.size(); start += windowSize)
    {
        std::ranges::shuffle(std::span(outputs).subspan(start, std::min(windowSize, outputs.size() - start)), random);
    }

    std::atomic_bool offering{true};
    std::atomic_size_t next{0};
    std::barrier start(static_cast<std::ptrdiff_t>(numberOfThreads) + 1);
    {
        std::vector<std::jthread> threads;
        threads.reserve(numberOfThreads);
        for (size_t thread = 0; thread < numberOfThreads; ++thread)
        {
            threads.emplace_back(
                [&]
                {
                    start.arrive_and_wait();
                    for (auto i = next++; i < outputs.size(); i = next++)
                    {
                        const auto [sequence, tuples] = outputs[i];
                        auto candidate = output(sequence, sequence, tuples, OriginId(1), Timestamp(sequence));
                        handler.emitClosing(candidate, false, INITIAL_CHUNK_NUMBER, true, pec);
                    }
                });
        }
        const std::jthread server(
            [&]
            {
                start.arrive_and_wait();
                while (offering)
                {
                    pec.runDueCallbacks(Clock::now());
                    std::this_thread::yield();
                }
            });
        threads.clear();
        offering = false;
    }

    /// No stop of the handler: what is still held has to leave through the callbacks.
    /// The timeout only guards against callbacks that never end.
    const auto giveUp = Clock::now() + 10s;
    while (pec.runDueCallbacks(Clock::now()) > 0)
    {
        ASSERT_LT(Clock::now(), giveUp) << "the callbacks kept rescheduling";
        std::this_thread::yield();
    }
    EXPECT_EQ(coverViolation(emitted(), OriginId(1), numberOfSequences, totalTuples), "");
}

}
