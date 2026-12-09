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

#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinPhysicalOperator.hpp>

#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/ConstantValuePhysicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinOperatorHandler.hpp>
#include <Join/NestedLoopStreamTableJoin/RefreshableFileTable.hpp>
#include <Pipelines/CompiledExecutablePipelineStage.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Files.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Watermark/MultiOriginWatermarkProcessor.hpp>
#include <gtest/gtest.h>
#include <Arena.hpp>
#include <BaseUnitTest.hpp>
#include <DataStructureTestUtils.hpp>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatterTestUtil.hpp>
#include <Pipeline.hpp>
#include <PipelineExecutionContext.hpp>
#include <options.hpp>
#include <val_arith.hpp>

namespace NES
{
namespace
{

constexpr uint32_t BUFFER_SIZE = 512;

struct JoinPipelineContext final : PipelineExecutionContext
{
    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        output.emplace_back(buffer);
        if (onFirstData && buffer.getNumberOfTuples() != 0)
        {
            std::exchange(onFirstData, {})();
        }
        return true;
    }

    TupleBuffer allocateTupleBuffer() override { return buffers->getBufferBlocking(); }

    WorkerThreadId getWorkerThreadId() const override { return INITIAL<WorkerThreadId>; }

    uint64_t getNumberOfWorkerThreads() const override { return 1; }

    std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return buffers; }

    PipelineId getPipelineId() const override { return INITIAL<PipelineId>; }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { FAIL() << "Unexpected repeated join task"; }

    using Handlers = std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>;

    Handlers& getOperatorHandlers() override { return handlers; }

    void setOperatorHandlers(Handlers& newHandlers) override { handlers = newHandlers; }

    TupleBuffer inputBuffer(OriginId origin, SequenceNumber sequence, Timestamp watermark)
    {
        auto buffer = allocateTupleBuffer();
        buffer.setOriginId(origin);
        buffer.setSequenceNumber(sequence);
        buffer.setChunkNumber(ChunkNumber{ChunkNumber::INITIAL});
        buffer.setLastChunk(true);
        buffer.setWatermark(watermark);
        buffer.setNumberOfTuples(0);
        return buffer;
    }

    std::shared_ptr<BufferManager> buffers = TestUtils::createBufferManager(BUFFER_SIZE, TestUtils::pooledBufferCountFor(BUFFER_SIZE));
    Handlers handlers;
    std::vector<TupleBuffer> output;
    std::function<void()> onFirstData;
};

class NestedLoopStreamTableJoinPhysicalOperatorTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("NestedLoopStreamTableJoinPhysicalOperatorTest.log", LogLevel::LOG_DEBUG); }
};

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, PublishesEOSWhenInputsCloseInReverseOrder)
{
    JoinPipelineContext pipeline;
    const OriginId streamOrigin{1};
    const OriginId tableOrigin{2};
    const OriginId outputOrigin{3};
    const auto joinHandlerId = getNextOperatorHandlerId();
    const auto emitHandlerId = getNextOperatorHandlerId();
    pipeline.handlers.emplace(
        joinHandlerId,
        std::make_shared<NestedLoopStreamTableJoinOperatorHandler>(
            std::vector{tableOrigin}, std::vector{streamOrigin, tableOrigin}, nullptr));
    pipeline.handlers.emplace(emitHandlerId, std::make_shared<EmitOperatorHandler>());

    const QualifiedUnboundField streamField{Identifier::parse("stream_key"), DataType::Type::UINT32};
    const QualifiedUnboundField tableField{Identifier::parse("table_key"), DataType::Type::UINT32};
    const Schema<QualifiedUnboundField, Ordered> streamSchema{streamField};
    const Schema<QualifiedUnboundField, Ordered> tableSchema{tableField};
    const Schema<QualifiedUnboundField, Ordered> outputSchema{streamField, tableField};
    const auto streamRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, streamSchema, MemoryLayoutType::ROW_LAYOUT);
    const auto tableRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, tableSchema, MemoryLayoutType::ROW_LAYOUT);
    NestedLoopStreamTableJoinPhysicalOperator join{
        joinHandlerId,
        ConstantBooleanValueFunction{true},
        streamRef,
        tableRef,
        std::make_shared<DefaultPagedVectorTupleLayout>(streamSchema),
        std::make_shared<DefaultPagedVectorTupleLayout>(tableSchema),
        {},
        {},
        outputOrigin,
        false};
    join.setChild(
        EmitPhysicalOperator{emitHandlerId, LowerSchemaProvider::lowerSchema(BUFFER_SIZE, outputSchema, MemoryLayoutType::ROW_LAYOUT)});

    Arena arena{pipeline.buffers};
    const auto processRow = [&](OriginId origin, const TupleBufferRef& ref, const QualifiedUnboundField& field)
    {
        auto buffer = pipeline.inputBuffer(origin, SequenceNumber{SequenceNumber::INITIAL}, Timestamp{Timestamp::INITIAL_VALUE});
        RecordBuffer input{BorrowedNautilusBuffer::from(&buffer)};
        ExecutionContext ctx{&pipeline, &arena};
        constexpr uint32_t joinKey = 42;
        Record row;
        row.write(field.getFullyQualifiedName(), VarVal(joinKey));
        nautilus::val<uint64_t> index = 0;
        ASSERT_TRUE(ref.writeRecord(index, input, row, ctx.pipelineMemoryProvider.bufferProvider).successful);
        input.setNumRecords(1);
        join.open(ctx, input);
        join.close(ctx, input);
    };
    processRow(streamOrigin, *streamRef, streamField);
    processRow(tableOrigin, *tableRef, tableField);

    const Timestamp eos{Timestamp::INFINITE_VALUE};
    const SequenceNumber endSequence{SequenceNumber::INITIAL + 1};
    auto tableEnd = pipeline.inputBuffer(tableOrigin, endSequence, eos);
    auto streamEnd = pipeline.inputBuffer(streamOrigin, endSequence, eos);
    RecordBuffer tableEOS{BorrowedNautilusBuffer::from(&tableEnd)};
    RecordBuffer streamEOS{BorrowedNautilusBuffer::from(&streamEnd)};
    ExecutionContext tableCtx{&pipeline, &arena};
    ExecutionContext streamCtx{&pipeline, &arena};
    join.open(tableCtx, tableEOS);
    join.open(streamCtx, streamEOS);
    join.close(streamCtx, streamEOS);
    join.close(tableCtx, tableEOS);

    const MultiOriginWatermarkProcessor downstream({outputOrigin});
    size_t joinedRows = 0;
    for (const auto& buffer : pipeline.output)
    {
        joinedRows += buffer.getNumberOfTuples();
        const auto update = downstream.updateWatermark(
            buffer.getWatermark(),
            SequenceData{buffer.getSequenceNumber(), buffer.getChunkNumber(), buffer.isLastChunk()},
            buffer.getOriginId());
        if (update.global == eos)
        {
            EXPECT_EQ(joinedRows, 1);
        }
    }
    EXPECT_EQ(joinedRows, 1);
    EXPECT_EQ(downstream.getCurrentWatermark(), eos);
}

class RefreshableFileTableTest : public NestedLoopStreamTableJoinPhysicalOperatorTest
{
protected:
    std::filesystem::path path = createUniqueFile("join-refresh-", ".csv").second;

    void replace(const std::string_view contents) const
    {
        const auto next = path.string() + ".next";
        std::ofstream out{next};
        out << contents;
        out.close();
        ASSERT_TRUE(out);
        std::filesystem::rename(next, path);
    }

public:
    void TearDown() override
    {
        std::error_code error;
        std::filesystem::remove(path, error);
        std::filesystem::remove(path.string() + ".next", error);
        NestedLoopStreamTableJoinPhysicalOperatorTest::TearDown();
    }
};

class RefreshableFileTableExecutionTest : public RefreshableFileTableTest, public testing::WithParamInterface<bool>
{
};

TEST_P(RefreshableFileTableExecutionTest, FileRevisionIsPinnedForTheWholeStreamBuffer)
{
    JoinPipelineContext pipeline;
    const OriginId stream{1};
    const OriginId output{3};
    const auto handlerId = getNextOperatorHandlerId();
    const auto emitId = getNextOperatorHandlerId();
    const QualifiedUnboundField event{Identifier::parse("event"), DataType::Type::UINT32};
    const QualifiedUnboundField value{Identifier::parse("value"), DataType::Type::UINT32};
    const Schema<QualifiedUnboundField, Ordered> streamSchema{event};
    const Schema<QualifiedUnboundField, Ordered> tableSchema{value};
    const Schema<QualifiedUnboundField, Ordered> resultSchema{event, value};
    const auto layout = MemoryLayoutType::ROW_LAYOUT;
    const auto streamRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, streamSchema, layout);
    const auto tableRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, tableSchema, layout);
    const auto outputRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, resultSchema, layout);
    auto tableLayout = std::make_shared<DefaultPagedVectorTupleLayout>(tableSchema);
    auto fileTable = std::make_shared<RefreshableFileTable>(
        path, RefreshableFileTable::csvLoader(InputFormatterTestUtil::provideInputFormatterDescriptor("CSV", {}), tableRef, tableLayout));
    pipeline.handlers.emplace(
        handlerId, std::make_shared<NestedLoopStreamTableJoinOperatorHandler>(std::vector<OriginId>{}, std::vector{stream}, fileTable));
    pipeline.handlers.emplace(emitId, std::make_shared<EmitOperatorHandler>());
    NestedLoopStreamTableJoinPhysicalOperator join{
        handlerId,
        ConstantBooleanValueFunction{true},
        streamRef,
        tableRef,
        std::make_shared<DefaultPagedVectorTupleLayout>(streamSchema),
        tableLayout,
        {},
        {},
        output,
        true};
    join.setChild(EmitPhysicalOperator{emitId, outputRef});
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", GetParam());
    options.setOption("engine.backend", std::string("mlir"));
    CompiledExecutablePipelineStage stage(std::make_shared<Pipeline>(join), pipeline.handlers, options);
    stage.start(pipeline);

    uint64_t sequence = SequenceNumber::INITIAL;
    const auto probe = [&](const uint32_t key, const uint64_t count, const Timestamp watermark)
    {
        auto buffer = pipeline.inputBuffer(stream, SequenceNumber{sequence++}, watermark);
        RecordBuffer input{BorrowedNautilusBuffer::from(&buffer)};
        Record row;
        row.write(event.getFullyQualifiedName(), VarVal(key));
        for (uint64_t i = 0; i < count; ++i)
        {
            nautilus::val<uint64_t> index = i;
            ASSERT_TRUE(streamRef->writeRecord(index, input, row, pipeline.buffers.get()).successful);
        }
        input.setNumRecords(count);
        stage.execute(buffer, pipeline);
    };

    std::filesystem::remove(path);
    const Timestamp initial{Timestamp::INITIAL_VALUE};
    probe(0, 0, initial);
    replace("10\n");
    constexpr size_t firstBufferRows = 100;
    pipeline.onFirstData = [&]
    {
        ASSERT_LT(pipeline.output.back().getNumberOfTuples(), firstBufferRows);
        const auto modified = std::filesystem::last_write_time(path);
        replace("20\n");
        std::filesystem::last_write_time(path, modified);
        std::async(std::launch::async, [&] { probe(2, 1, initial); }).get();
    };
    probe(1, firstBufferRows, initial);

    size_t oldRows = 0;
    size_t newRows = 0;
    for (auto& buffer : pipeline.output)
    {
        EXPECT_NE(buffer.getWatermark(), Timestamp{Timestamp::INFINITE_VALUE});
        const RecordBuffer records{BorrowedNautilusBuffer::from(&buffer)};
        for (nautilus::val<uint64_t> i = 0; i < records.getNumRecords(); ++i)
        {
            const auto row = outputRef->readRecord(outputRef->getAllFieldNames(), records, i);
            if (row.read(event.getFullyQualifiedName()) == VarVal(uint32_t{1}))
            {
                EXPECT_TRUE(row.read(value.getFullyQualifiedName()) == VarVal(uint32_t{10}));
                ++oldRows;
            }
            else
            {
                EXPECT_TRUE(row.read(event.getFullyQualifiedName()) == VarVal(uint32_t{2}));
                EXPECT_TRUE(row.read(value.getFullyQualifiedName()) == VarVal(uint32_t{20}));
                ++newRows;
            }
        }
    }
    EXPECT_EQ(oldRows, firstBufferRows);
    EXPECT_EQ(newRows, 1);
    std::filesystem::remove(path);
    const Timestamp eos{Timestamp::INFINITE_VALUE};
    probe(0, 0, eos);
    EXPECT_EQ(pipeline.output.back().getWatermark(), eos);
    stage.stop(pipeline);
}

INSTANTIATE_TEST_SUITE_P(ExecutionModes, RefreshableFileTableExecutionTest, testing::Bool());

TEST_F(RefreshableFileTableTest, ConcurrentPinsReuseCompletedSnapshots)
{
    JoinPipelineContext pipeline;
    replace("7\n");
    const Schema<QualifiedUnboundField, Ordered> schema{QualifiedUnboundField{Identifier::parse("value"), DataType::Type::UINT32}};
    const auto load = RefreshableFileTable::csvLoader(
        InputFormatterTestUtil::provideInputFormatterDescriptor("CSV", {}),
        LowerSchemaProvider::lowerSchema(BUFFER_SIZE, schema, MemoryLayoutType::ROW_LAYOUT),
        std::make_shared<DefaultPagedVectorTupleLayout>(schema));
    std::atomic_uint loads{0};
    RefreshableFileTable table{
        path,
        [&](const int descriptor, const auto& buffers)
        {
            ++loads;
            return load(descriptor, buffers);
        }};

    constexpr int callers = 4;
    std::barrier start{callers};
    std::vector<std::future<TupleBuffer>> pins;
    pins.reserve(callers);
    for (int i = 0; i < callers; ++i)
    {
        pins.emplace_back(
            std::async(
                std::launch::async,
                [&]
                {
                    start.arrive_and_wait();
                    return table.pin(pipeline.buffers);
                }));
    }
    auto original = pins.front().get();
    for (size_t i = 1; i < pins.size(); ++i)
    {
        EXPECT_EQ(pins.at(i).get().getAvailableMemoryArea().data(), original.getAvailableMemoryArea().data());
    }
    EXPECT_EQ(table.pin(pipeline.buffers).getAvailableMemoryArea().data(), original.getAvailableMemoryArea().data());

    EXPECT_EQ(loads.load(), 1);

    replace("8\n9");
    EXPECT_EQ(PagedVector::load(table.pin(pipeline.buffers)).getTotalNumberOfRecords(), 2);
    EXPECT_EQ(loads.load(), 2);
    std::string malformed;
    for (size_t i = 0; i < BUFFER_SIZE; ++i)
    {
        malformed += "8\n";
    }
    replace(malformed + "9,10\n");
    ASSERT_EXCEPTION_ERRORCODE((std::ignore = table.pin(pipeline.buffers)), ErrorCode::CannotFormatSourceData);
    ASSERT_EXCEPTION_ERRORCODE((std::ignore = table.pin(pipeline.buffers)), ErrorCode::CannotFormatSourceData);
    replace("");
    EXPECT_EQ(PagedVector::load(table.pin(pipeline.buffers)).getTotalNumberOfRecords(), 0);
    EXPECT_EQ(PagedVector::load(original).getTotalNumberOfRecords(), 1);
}

TEST_F(RefreshableFileTableTest, ReplacesSnapshotWithConstrainedExecutionPool)
{
    constexpr uint64_t poolBuffers = 12;
    constexpr size_t firstRows = 24;
    constexpr size_t nextRows = 25;
    const auto buffers = TestUtils::createBufferManager(BUFFER_SIZE, poolBuffers);
    const Schema<QualifiedUnboundField, Ordered> schema{QualifiedUnboundField{Identifier::parse("label"), DataType::Type::VARSIZED}};
    const auto load = RefreshableFileTable::csvLoader(
        InputFormatterTestUtil::provideInputFormatterDescriptor("CSV", {}),
        LowerSchemaProvider::lowerSchema(BUFFER_SIZE, schema, MemoryLayoutType::ROW_LAYOUT),
        std::make_shared<DefaultPagedVectorTupleLayout>(schema));
    const auto revision = [](const size_t count, const char value)
    {
        constexpr size_t valueSize = 120;
        const auto row = std::string(valueSize, value) + '\n';
        std::string csv;
        for (size_t i = 0; i < count; ++i)
        {
            csv += row;
        }
        return csv;
    };

    RefreshableFileTable table{path, load};
    replace(revision(firstRows, 'a'));
    const auto original = table.pin(buffers);
    ASSERT_EQ(PagedVector::load(original).getTotalNumberOfRecords(), firstRows);

    replace(revision(nextRows, 'b'));
    {
        const auto coldBuffers = TestUtils::createBufferManager(BUFFER_SIZE, poolBuffers);
        RefreshableFileTable freshTable{path, load};
        ASSERT_EQ(PagedVector::load(freshTable.pin(coldBuffers)).getTotalNumberOfRecords(), nextRows);
    }
    EXPECT_EQ(PagedVector::load(table.pin(buffers)).getTotalNumberOfRecords(), nextRows);
    EXPECT_EQ(PagedVector::load(original).getTotalNumberOfRecords(), firstRows);
}

TEST_F(RefreshableFileTableTest, BoundsStagingForRecordsThatSpanReads)
{
    constexpr uint64_t poolBuffers = 12;
    const auto buffers = TestUtils::createBufferManager(BUFFER_SIZE, poolBuffers);
    const QualifiedUnboundField value{Identifier::parse("value"), DataType::Type::UINT32};
    const Schema<QualifiedUnboundField, Ordered> schema{value};
    const auto layout = std::make_shared<DefaultPagedVectorTupleLayout>(schema);
    RefreshableFileTable table{
        path,
        RefreshableFileTable::csvLoader(
            InputFormatterTestUtil::provideInputFormatterDescriptor("CSV", {}),
            LowerSchemaProvider::lowerSchema(BUFFER_SIZE, schema, MemoryLayoutType::ROW_LAYOUT),
            layout)};

    replace(std::string(size_t{BUFFER_SIZE} * 2, '0') + "7\n9");
    auto original = table.pin(buffers);
    ASSERT_EQ(PagedVector::load(original).getTotalNumberOfRecords(), 2);
    const PagedVectorRef snapshot{BorrowedNautilusBuffer::from(&original), layout};
    auto row = snapshot.begin();
    EXPECT_TRUE((*row).read(value.getFullyQualifiedName()) == VarVal(uint32_t{7}));
    ++row;
    EXPECT_TRUE((*row).read(value.getFullyQualifiedName()) == VarVal(uint32_t{9}));

    constexpr size_t oversizedRecordBytes = size_t{128} * 1024;
    replace(std::string(oversizedRecordBytes, '0') + '7');
    ASSERT_EXCEPTION_ERRORCODE((std::ignore = table.pin(buffers)), ErrorCode::BufferAllocationFailure);
    EXPECT_EQ(PagedVector::load(original).getTotalNumberOfRecords(), 2);

    replace("8\n");
    EXPECT_EQ(PagedVector::load(table.pin(buffers)).getTotalNumberOfRecords(), 1);
}

}
}
