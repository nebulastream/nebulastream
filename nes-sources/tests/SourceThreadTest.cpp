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


/// NOLINTBEGIN(readability-magic-numbers) Numeric values are fixture data in these tests.
#include <algorithm>
#include <chrono>
#include <concepts>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <ranges>
#include <source_location>
#include <stop_token>
#include <thread>
#include <utility>
#include <variant>
#include <vector>
#include <unistd.h>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceReturnType.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <bits/chrono.h>
#include <fmt/chrono.h>
#include <folly/Synchronized.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <BackpressureManager.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <SourceThread.hpp>
#include <TestSource.hpp>
#include <nameof.hpp>

namespace NES
{
namespace
{
constexpr std::chrono::milliseconds DEFAULT_TIMEOUT = std::chrono::milliseconds(100);
constexpr std::chrono::milliseconds DEFAULT_LONG_TIMEOUT = std::chrono::milliseconds(1000);
constexpr size_t DEFAULT_BUFFER_SIZE = 8192;
constexpr size_t DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER = 23;
constexpr size_t DEFAULT_NUMBER_OF_LOCAL_BUFFERS = 100;
constexpr uint32_t POOLED_BUFFER_SIZE = 8192;
constexpr uint32_t NUMBER_OF_POOLED_BUFFERS = 1024;
constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
constexpr double UNPOOLED_MEMORY_FRACTION = 0.9;
constexpr size_t TOTAL_MEMORY_IN_BYTES = 10 * static_cast<size_t>(NUMBER_OF_POOLED_BUFFERS) * POOLED_BUFFER_SIZE;

class MetadataSource final : public Source
{
public:
    explicit MetadataSource(OriginId originId, Timestamp watermark) : originId(originId), watermark(watermark) { }

    void open(std::shared_ptr<AbstractBufferProvider>) override { }

    void close() override { }

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& buffer, const std::stop_token&) override
    {
        if (emitted)
        {
            return FillTupleBufferResult::eos();
        }
        emitted = true;
        buffer.setOriginId(originId);
        buffer.setSequenceNumber(SequenceNumber{42});
        buffer.setWatermark(watermark);
        return FillTupleBufferResult::withBytes(0);
    }

    [[nodiscard]] bool addsMetadata() const override { return true; }

protected:
    [[nodiscard]] std::ostream& toString(std::ostream& str) const override { return str << "MetadataSource"; }

private:
    OriginId originId;
    Timestamp watermark;
    bool emitted = false;
};

}

using namespace std::literals;

class SourceThreadTest : public Testing::BaseUnitTest
{
public:
    size_t pageSize = getpagesize();

    static void SetUpTestSuite()
    {
        Logger::setupLogging("SourceThreadTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup SourceThreadTest test class.");
    }

    void SetUp() override { Testing::BaseUnitTest::SetUp(); }
};

struct RecordingEmitFunction
{
    void operator()(SourceReturnType::SourceReturnType emittedData)
    {
        auto value = std::visit(
            [&]<typename T>(T emitted) -> SourceReturnType::SourceReturnType
            {
                if constexpr (std::same_as<T, SourceReturnType::Data>)
                {
                    /// Release old Buffer
                    return SourceReturnType::Data{deepCopyBuffer(emitted.buffer, bm)};
                }
                else
                {
                    return emitted;
                }
            },
            emittedData);
        recordedEmits.lock()->emplace_back(std::move(value));
        block.notify_one();
    }

    AbstractBufferProvider& bm;
    folly::Synchronized<std::vector<SourceReturnType::SourceReturnType>, std::mutex> recordedEmits;
    std::condition_variable block;
};

void wait_for_emits(RecordingEmitFunction& recorder, size_t numberOfEmits, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "wait_for_emits");
    auto records = recorder.recordedEmits.lock();
    if (records->size() >= numberOfEmits)
    {
        return;
    }
    EXPECT_TRUE(recorder.block.wait_for(records.as_lock(), DEFAULT_LONG_TIMEOUT, [&]() { return records->size() >= numberOfEmits; }))
        << "Timeout waiting for " << numberOfEmits << " emits";
}

void verify_non_blocking_stop(SourceThread& sourceThread, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "verify_non_block_stop");
    auto calledStop = std::chrono::high_resolution_clock::now();
    sourceThread.stop();
    auto stopDone = std::chrono::high_resolution_clock::now();
    EXPECT_LT(stopDone - calledStop, DEFAULT_LONG_TIMEOUT)
        << fmt::format("Stopping a SourceThread exceeded its {} deadline", DEFAULT_LONG_TIMEOUT);
}

void verify_non_blocking_start(
    SourceThread& sourceThread, SourceReturnType::EmitFunction emitFn, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "verify_non_block_start");
    auto calledStart = std::chrono::high_resolution_clock::now();
    EXPECT_TRUE(sourceThread.start(std::move(emitFn)));
    auto startDone = std::chrono::high_resolution_clock::now();
    EXPECT_LT(startDone - calledStart, DEFAULT_TIMEOUT)
        << fmt::format("Starting a SourceThread should be non blocking. We estimate a block with around {}", DEFAULT_TIMEOUT);
}

void verify_no_events(RecordingEmitFunction& recorder, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "verify_no_events");
    EXPECT_THAT(*recorder.recordedEmits.lock(), ::testing::SizeIs(0)) << "Expected no source events to be emitted";
}

template <typename T>
void verify_last_event(RecordingEmitFunction& recorder, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "verify_last_event");
    EXPECT_THAT(*recorder.recordedEmits.lock(), ::testing::SizeIs(::testing::Gt(0))) << "Expected source events to be emitted";
    auto& lastEvent = recorder.recordedEmits.lock()->back();
    EXPECT_TRUE(std::holds_alternative<T>(lastEvent)) << "Last event was not a `" << NAMEOF_TYPE(T) << "` event";
}

void verify_number_of_emits(
    RecordingEmitFunction& recorder, size_t numberOfEmits, std::source_location location = std::source_location::current())
{
    const testing::ScopedTrace scopedTrace(location.file_name(), static_cast<int>(location.line()), "verify_number_of_emits");
    EXPECT_THAT(*recorder.recordedEmits.lock(), ::testing::SizeIs(numberOfEmits))
        << "Expected " << numberOfEmits << " source events to be emitted";

    std::vector<SequenceNumber> sequenceNumbers;
    for (size_t i = 0; i < numberOfEmits; ++i)
    {
        auto& emitted = recorder.recordedEmits.lock()->at(i);
        if (auto* data = std::get_if<SourceReturnType::Data>(&emitted))
        {
            sequenceNumbers.push_back(data->buffer.getSequenceNumber());
        }
    }
    auto expectedView = std::views::iota(static_cast<size_t>(0), sequenceNumbers.size())
        | std::views::transform([](auto seq) { return SequenceNumber(seq + 1); });
    std::vector<SequenceNumber> expected;
    std::ranges::copy(expectedView, std::back_inserter(expected));
    EXPECT_THAT(sequenceNumbers, ::testing::ContainerEq(expected));
}

/// The final watermark is the last data buffer, directly before the EoS.
void verify_final_watermark(RecordingEmitFunction& recorder)
{
    const auto events = recorder.recordedEmits.lock();
    ASSERT_GE(events->size(), 2U);
    const auto& event = events->at(events->size() - 2);
    const auto* data = std::get_if<SourceReturnType::Data>(&event);
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->buffer.getNumberOfTuples(), 0);
    EXPECT_EQ(data->buffer.getWatermark().getRawValue(), Timestamp::INFINITE_VALUE);
}

TEST_F(SourceThreadTest, CompletesMetadataSourceWithoutSynthesizingFinalWatermark)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    SourceThread sourceThread(
        std::move(backpressureListener), {INITIAL<OriginId>}, bm, std::make_unique<MetadataSource>(INITIAL<OriginId>, Timestamp{5000}));
    verify_non_blocking_start(
        sourceThread,
        [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
        {
            recorder(std::move(ret));
            return SourceReturnType::EmitResult::SUCCESS;
        });
    wait_for_emits(recorder, 2);
    verify_non_blocking_stop(sourceThread);

    const auto events = recorder.recordedEmits.lock();
    ASSERT_EQ(events->size(), 2);
    const auto* data = std::get_if<SourceReturnType::Data>(&events->at(0));
    ASSERT_NE(data, nullptr);
    EXPECT_EQ(data->buffer.getOriginId(), INITIAL<OriginId>);
    EXPECT_EQ(data->buffer.getSequenceNumber(), SequenceNumber{42});
    EXPECT_EQ(data->buffer.getWatermark(), Timestamp{5000});
    EXPECT_TRUE(std::holds_alternative<SourceReturnType::EoS>(events->at(1)));
}

namespace
{
class MockSource : public Source
{
public:
    MOCK_METHOD(FillTupleBufferResult, fillTupleBuffer, (TupleBuffer&, const std::stop_token&), (override));
    MOCK_METHOD(void, open, (std::shared_ptr<AbstractBufferProvider>), (override));
    MOCK_METHOD(void, close, (), (override));
    MOCK_METHOD(bool, addsMetadata, (), (const, override));

protected:
    std::ostream& toString(std::ostream& out) const override { return out << "MockSource"; }
};

class SourceMultiOriginTest : public SourceThreadTest
{
protected:
    std::shared_ptr<BufferManager> bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    RecordingEmitFunction recorder{.bm = *bm, .recordedEmits = {}, .block = {}};
    BackpressureManager backpressure{{INITIAL<OriginId>}, {}};

    std::unique_ptr<SourceThread>
    start(std::unique_ptr<MockSource> source, bool addsMetadata, std::vector<OriginId> originIds = {INITIAL<OriginId>})
    {
        EXPECT_CALL(*source, open(testing::Eq(bm)));
        EXPECT_CALL(*source, addsMetadata()).WillOnce(testing::Return(addsMetadata));
        auto thread
            = std::make_unique<SourceThread>(backpressure.getListener(INITIAL<OriginId>), std::move(originIds), bm, std::move(source));
        verify_non_blocking_start(
            *thread,
            [this](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        return thread;
    }
};
}

TEST_F(SourceMultiOriginTest, MultiOriginMetadataSourceForwardsUntouchedWithoutSynthesizingWatermarks)
{
    auto source = std::make_unique<testing::StrictMock<MockSource>>();
    EXPECT_CALL(*source, close()).Times(1);
    EXPECT_CALL(*source, fillTupleBuffer(testing::_, testing::_))
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(7));
                output.setSequenceNumber(SequenceNumber(1));
                output.setChunkNumber(ChunkNumber(1));
                output.setLastChunk(true);
                return Source::FillTupleBufferResult::withBytes(12);
            })
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(9));
                output.setSequenceNumber(SequenceNumber(5));
                output.setChunkNumber(ChunkNumber(2));
                output.setLastChunk(false);
                return Source::FillTupleBufferResult::withBytes(18);
            })
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(7));
                output.setSequenceNumber(SequenceNumber(2));
                output.setWatermark(Timestamp{Timestamp::INFINITE_VALUE});
                return Source::FillTupleBufferResult::withBytes(0);
            })
        .WillOnce(testing::Return(Source::FillTupleBufferResult::eos()));

    auto thread = start(std::move(source), true, {OriginId(7), OriginId(9)});
    wait_for_emits(recorder, 4);
    verify_non_blocking_stop(*thread);

    const auto records = recorder.recordedEmits.lock();
    ASSERT_EQ(records->size(), 4);

    const auto& out0 = std::get<SourceReturnType::Data>(records->at(0)).buffer;
    EXPECT_EQ(out0.getOriginId(), OriginId(7));
    EXPECT_EQ(out0.getSequenceNumber(), SequenceNumber(1));
    EXPECT_EQ(out0.getNumberOfTuples(), 12);

    const auto& out1 = std::get<SourceReturnType::Data>(records->at(1)).buffer;
    EXPECT_EQ(out1.getOriginId(), OriginId(9));
    EXPECT_EQ(out1.getSequenceNumber(), SequenceNumber(5));
    EXPECT_EQ(out1.getChunkNumber(), ChunkNumber(2));
    EXPECT_FALSE(out1.isLastChunk());
    EXPECT_EQ(out1.getNumberOfTuples(), 18);

    const auto& out2 = std::get<SourceReturnType::Data>(records->at(2)).buffer;
    EXPECT_EQ(out2.getOriginId(), OriginId(7));
    EXPECT_EQ(out2.getSequenceNumber(), SequenceNumber(2));
    EXPECT_EQ(out2.getNumberOfTuples(), 0);
    EXPECT_EQ(out2.getWatermark().getRawValue(), Timestamp::INFINITE_VALUE);

    EXPECT_TRUE(std::holds_alternative<SourceReturnType::EoS>(records->at(3)));
}

TEST_F(SourceMultiOriginTest, MultiOriginSourceWithoutMetadataAssignsPerOriginSequencesAndFinalWatermarks)
{
    auto source = std::make_unique<testing::StrictMock<MockSource>>();
    EXPECT_CALL(*source, close()).Times(1);
    EXPECT_CALL(*source, fillTupleBuffer(testing::_, testing::_))
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(7));
                return Source::FillTupleBufferResult::withBytes(10);
            })
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(9));
                return Source::FillTupleBufferResult::withBytes(20);
            })
        .WillOnce(
            [](TupleBuffer& output, const std::stop_token&)
            {
                output.setOriginId(OriginId(7));
                return Source::FillTupleBufferResult::withBytes(30);
            })
        .WillOnce(testing::Return(Source::FillTupleBufferResult::eos()));

    auto thread = start(std::move(source), false, {OriginId(7), OriginId(9), OriginId(7)});
    wait_for_emits(recorder, 6);
    verify_non_blocking_stop(*thread);

    const auto records = recorder.recordedEmits.lock();
    ASSERT_EQ(records->size(), 6);

    const auto& data0 = std::get<SourceReturnType::Data>(records->at(0)).buffer;
    EXPECT_EQ(data0.getOriginId(), OriginId(7));
    EXPECT_EQ(data0.getSequenceNumber(), SequenceNumber(1));
    EXPECT_EQ(data0.getNumberOfTuples(), 10);

    const auto& data1 = std::get<SourceReturnType::Data>(records->at(1)).buffer;
    EXPECT_EQ(data1.getOriginId(), OriginId(9));
    EXPECT_EQ(data1.getSequenceNumber(), SequenceNumber(1));
    EXPECT_EQ(data1.getNumberOfTuples(), 20);

    const auto& data2 = std::get<SourceReturnType::Data>(records->at(2)).buffer;
    EXPECT_EQ(data2.getOriginId(), OriginId(7));
    EXPECT_EQ(data2.getSequenceNumber(), SequenceNumber(2));
    EXPECT_EQ(data2.getNumberOfTuples(), 30);

    const auto& wm0 = std::get<SourceReturnType::Data>(records->at(3)).buffer;
    EXPECT_EQ(wm0.getOriginId(), OriginId(7));
    EXPECT_EQ(wm0.getSequenceNumber(), SequenceNumber(3));
    EXPECT_EQ(wm0.getNumberOfTuples(), 0);
    EXPECT_EQ(wm0.getWatermark().getRawValue(), Timestamp::INFINITE_VALUE);

    const auto& wm1 = std::get<SourceReturnType::Data>(records->at(4)).buffer;
    EXPECT_EQ(wm1.getOriginId(), OriginId(9));
    EXPECT_EQ(wm1.getSequenceNumber(), SequenceNumber(2));
    EXPECT_EQ(wm1.getNumberOfTuples(), 0);
    EXPECT_EQ(wm1.getWatermark().getRawValue(), Timestamp::INFINITE_VALUE);

    EXPECT_TRUE(std::holds_alternative<SourceReturnType::EoS>(records->at(5)));
}

/// Internal Stop by destroying the SourceThread
TEST_F(SourceThreadTest, DestructionOfStartedSourceThread)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    auto control = std::make_shared<TestSourceControl>();
    {
        SourceThread sourceThread(
            std::move(backpressureListener),
            {INITIAL<OriginId>},
            bm,

            std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
    }

    verify_no_events(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->waitUntilClosed()) << "The SourceThread destructor should stop the implementation";
    EXPECT_TRUE(control->wasDestroyed()) << "The SourceThread destructor should destroy the implementation";
}

TEST_F(SourceThreadTest, NoOpDestruction)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    auto control = std::make_shared<TestSourceControl>();
    {
        const SourceThread sourceThread(
            backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
    }

    verify_no_events(recorder);
    EXPECT_FALSE(control->wasOpened());
    EXPECT_FALSE(control->wasClosed()) << "The SourceThread should not close the implementation if the source was never started";
    EXPECT_TRUE(control->wasDestroyed()) << "The SourceThread destructor should destroy the implementation regardless";
}

TEST_F(SourceThreadTest, FailureDuringRunning)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    auto control = std::make_shared<TestSourceControl>();
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectError("I should fail");
    {
        SourceThread sourceThread(backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 3);
        verify_non_blocking_stop(sourceThread);
    }

    verify_number_of_emits(recorder, 3);
    verify_last_event<SourceReturnType::Error>(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->wasClosed()) << "The SourceThread should attempt to close the implementation if the source was started";
    EXPECT_TRUE(control->wasDestroyed()) << "The SourceThread destructor should destroy the implementation regardless";
}

TEST_F(SourceThreadTest, FailureDuringOpen)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    auto control = std::make_shared<TestSourceControl>();
    control->failDuringOpen(std::chrono::milliseconds(0));
    {
        SourceThread sourceThread(backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 1);
        verify_non_blocking_stop(sourceThread);
    }

    verify_number_of_emits(recorder, 1);
    verify_last_event<SourceReturnType::Error>(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_FALSE(control->wasClosed()) << "The SourceThread should not close the implementation if the source was never started";
    EXPECT_TRUE(control->wasDestroyed()) << "The SourceThread destructor should destroy the implementation regardless";
}

TEST_F(SourceThreadTest, SimpleCaseWithInternalStop)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    RecordingEmitFunction recorder(*bm);
    auto control = std::make_shared<TestSourceControl>();
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    {
        SourceThread sourceThread(backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 3);
        verify_non_blocking_stop(sourceThread);
    }

    verify_number_of_emits(recorder, 3);
    verify_last_event<SourceReturnType::Data>(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->wasClosed());
    EXPECT_TRUE(control->wasDestroyed());
}

TEST_F(SourceThreadTest, EoSFromSourceWithStop)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    RecordingEmitFunction recorder(*bm);
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    auto control = std::make_shared<TestSourceControl>();
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    {
        SourceThread sourceThread(backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const std::stop_token&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 3);
        control->injectEoS();
        wait_for_emits(recorder, 5);
        verify_non_blocking_stop(sourceThread);
    }

    verify_number_of_emits(recorder, 5);
    verify_last_event<SourceReturnType::EoS>(recorder);
    verify_final_watermark(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->wasClosed());
    EXPECT_TRUE(control->wasDestroyed());
}

TEST_F(SourceThreadTest, ApplyBackbressure)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    RecordingEmitFunction recorder(*bm);
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto backpressureListener = backpressure.getListener(INITIAL<OriginId>);
    auto backpressureVoter = backpressure.newExternalVoter();
    backpressureVoter.applyBackpressureToAll();
    auto control = std::make_shared<TestSourceControl>();
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectEoS();
    {
        SourceThread sourceThread(backpressureListener, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const auto&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        EXPECT_FALSE(control->wasClosed());
        wait_for_emits(recorder, 0);
        backpressureVoter.releaseBackpressureToAll();
        wait_for_emits(recorder, 5);
        verify_non_blocking_stop(sourceThread);
    }

    verify_number_of_emits(recorder, 5);
    verify_last_event<SourceReturnType::EoS>(recorder);
    verify_final_watermark(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->wasClosed());
    EXPECT_TRUE(control->wasDestroyed());
}

TEST_F(SourceThreadTest, StopDuringBackpressure)
{
    auto bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    RecordingEmitFunction recorder(*bm);
    const BackpressureManager backpressure({INITIAL<OriginId>}, {});
    auto ingestion = backpressure.getListener(INITIAL<OriginId>);
    auto backpressureVoter = backpressure.newExternalVoter();
    backpressureVoter.applyBackpressureToAll();
    auto control = std::make_shared<TestSourceControl>();
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectData(std::vector{DEFAULT_BUFFER_SIZE, std::byte(0)}, DEFAULT_NUMBER_OF_TUPLES_IN_BUFFER);
    control->injectEoS();
    {
        SourceThread sourceThread(ingestion, {INITIAL<OriginId>}, bm, std::make_unique<TestSource>(INITIAL<OriginId>, control));
        verify_non_blocking_start(
            sourceThread,
            [&](SourceReturnType::SourceReturnType ret, const auto&)
            {
                recorder(std::move(ret));
                return SourceReturnType::EmitResult::SUCCESS;
            });
        wait_for_emits(recorder, 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        EXPECT_FALSE(control->wasClosed());
        wait_for_emits(recorder, 0);
        verify_non_blocking_stop(sourceThread);
    }

    verify_no_events(recorder);
    EXPECT_TRUE(control->wasOpened());
    EXPECT_TRUE(control->wasClosed());
    EXPECT_TRUE(control->wasDestroyed());
}

}

/// NOLINTEND(readability-magic-numbers)
