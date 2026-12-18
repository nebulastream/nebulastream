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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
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
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Watermark/MultiOriginWatermarkProcessor.hpp>
#include <gtest/gtest.h>
#include <Arena.hpp>
#include <BackpressureManager.hpp>
#include <BaseUnitTest.hpp>
#include <CompilationContext.hpp>
#include <DataStructureTestUtils.hpp>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <ExecutionContext.hpp>
#include <PipelineExecutionContext.hpp>
#include <val_arith.hpp>

namespace NES
{
namespace
{

constexpr uint32_t BUFFER_SIZE = 512;

struct JoinPipelineContext final : PipelineExecutionContext
{
    JoinPipelineContext(const std::vector<OriginId>& sources, OriginMaps origins) : backpressure(sources, std::move(origins)) { }

    InternalBackpressureVoter newInternalBackpressureVoter(const OriginId outputOrigin) override
    {
        return backpressure.newInternalVoter(outputOrigin);
    }

    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        output.emplace_back(buffer);
        return true;
    }

    TupleBuffer allocateTupleBuffer() override { return buffers->getBufferBlocking(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return INITIAL<WorkerThreadId>; }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return 1; }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return buffers; }

    [[nodiscard]] PipelineId getPipelineId() const override { return INITIAL<PipelineId>; }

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
    BackpressureManager backpressure;
    Handlers handlers;
    std::vector<TupleBuffer> output;
};

class NestedLoopStreamTableJoinPhysicalOperatorTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("NestedLoopStreamTableJoinPhysicalOperatorTest.log", LogLevel::LOG_DEBUG); }
};

enum class StreamCloseOrder : uint8_t
{
    BeforeTableCompletion,
    AfterTableCompletion,
};

enum class TableEndOpens : uint8_t
{
    BeforeStreamEnd,
    AfterStreamEndCloses,
};

struct JoinExecution
{
    const OriginId streamOrigin{1};
    const OriginId tableOrigin{2};
    const OriginId outputOrigin{3};
    const std::vector<OriginId> inputs{streamOrigin, tableOrigin};
    JoinPipelineContext pipeline{inputs, {.sourcesOfOrigins = {{outputOrigin, inputs}}, .inputsOfOrigins = {{outputOrigin, inputs}}}};
    const OperatorHandlerId joinHandlerId = getNextOperatorHandlerId();

    const QualifiedUnboundField streamField{Identifier::parse("stream_key"), DataType::Type::UINT32};
    const QualifiedUnboundField tableField{Identifier::parse("table_key"), DataType::Type::UINT32};
    const Schema<QualifiedUnboundField, Ordered> streamSchema{streamField};
    const Schema<QualifiedUnboundField, Ordered> tableSchema{tableField};
    const Schema<QualifiedUnboundField, Ordered> outputSchema{streamField, tableField};
    const std::shared_ptr<TupleBufferRef> streamRef
        = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, streamSchema, MemoryLayoutType::ROW_LAYOUT);
    const std::shared_ptr<TupleBufferRef> tableRef
        = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, tableSchema, MemoryLayoutType::ROW_LAYOUT);
    NestedLoopStreamTableJoinPhysicalOperator join{
        joinHandlerId,
        ConstantBooleanValueFunction{true},
        streamRef,
        tableRef,
        std::make_shared<DefaultPagedVectorTupleLayout>(streamSchema),
        std::make_shared<DefaultPagedVectorTupleLayout>(tableSchema),
        {},
        {},
        outputOrigin};
    Arena arena{pipeline.buffers};
    ExecutionContext lifecycleCtx{&pipeline, &arena};

    JoinExecution()
    {
        const auto emitHandlerId = getNextOperatorHandlerId();
        pipeline.handlers.emplace(
            joinHandlerId,
            std::make_shared<NestedLoopStreamTableJoinOperatorHandler>(
                outputOrigin, std::vector{streamOrigin}, std::vector{tableOrigin}, BUFFER_SIZE));
        pipeline.handlers.emplace(emitHandlerId, std::make_shared<EmitOperatorHandler>());
        join.setChild(
            EmitPhysicalOperator{emitHandlerId, LowerSchemaProvider::lowerSchema(BUFFER_SIZE, outputSchema, MemoryLayoutType::ROW_LAYOUT)});
        auto engine = TestUtils::makeEngine(TestUtils::EngineMode::Interpreter);
        auto module = engine.createModule();
        CompilationContext compilationCtx{module};
        join.setup(lifecycleCtx, compilationCtx);
    }

    void writeRow(RecordBuffer& input) const
    {
        constexpr uint32_t joinKey = 42;
        const bool stream = input.getOriginId() == streamOrigin;
        const auto& field = stream ? streamField : tableField;
        const auto& ref = stream ? streamRef : tableRef;
        Record row;
        row.write(field.getFullyQualifiedName(), VarVal(joinKey));
        nautilus::val<uint64_t> index = 0;
        ASSERT_TRUE(ref->writeRecord(index, input, row, lifecycleCtx.pipelineMemoryProvider.bufferProvider).successful);
        input.setNumRecords(1);
    }

    void checkCloseOrder(StreamCloseOrder streamCloseOrder, TableEndOpens tableEndOpens);
};

void JoinExecution::checkCloseOrder(const StreamCloseOrder streamCloseOrder, const TableEndOpens tableEndOpens)
{
    const auto streamGate = pipeline.backpressure.getListener(streamOrigin);
    EXPECT_TRUE(streamGate.isBlocked());
    EXPECT_FALSE(pipeline.backpressure.getListener(tableOrigin).isBlocked());
    constexpr Timestamp finiteWatermark{100};
    auto streamBuffer = pipeline.inputBuffer(streamOrigin, INITIAL_SEQ_NUMBER, finiteWatermark);
    RecordBuffer streamData{BorrowedNautilusBuffer::from(&streamBuffer)};
    writeRow(streamData);
    ExecutionContext streamDataCtx{&pipeline, &arena};
    join.open(streamDataCtx, streamData);
    if (streamCloseOrder == StreamCloseOrder::BeforeTableCompletion)
    {
        join.close(streamDataCtx, streamData);
    }

    auto tableBuffer = pipeline.inputBuffer(tableOrigin, INITIAL_SEQ_NUMBER, finiteWatermark);
    RecordBuffer tableData{BorrowedNautilusBuffer::from(&tableBuffer)};
    writeRow(tableData);
    ExecutionContext tableDataCtx{&pipeline, &arena};
    join.open(tableDataCtx, tableData);
    join.close(tableDataCtx, tableData);
    for (const auto& buffer : pipeline.output)
    {
        EXPECT_EQ(buffer.getWatermark(), Timestamp{Timestamp::INITIAL_VALUE});
    }

    const Timestamp eos{Timestamp::INFINITE_VALUE};
    const SequenceNumber endSequence{SequenceNumber::INITIAL + 1};
    auto tableEnd = pipeline.inputBuffer(tableOrigin, endSequence, eos);
    auto streamEnd = pipeline.inputBuffer(streamOrigin, endSequence, eos);
    RecordBuffer tableEOS{BorrowedNautilusBuffer::from(&tableEnd)};
    RecordBuffer streamEOS{BorrowedNautilusBuffer::from(&streamEnd)};
    ExecutionContext tableCtx{&pipeline, &arena};
    ExecutionContext streamCtx{&pipeline, &arena};
    if (tableEndOpens == TableEndOpens::BeforeStreamEnd)
    {
        join.open(tableCtx, tableEOS);
    }
    join.open(streamCtx, streamEOS);
    join.close(streamCtx, streamEOS);
    EXPECT_TRUE(streamGate.isBlocked());
    if (tableEndOpens == TableEndOpens::AfterStreamEndCloses)
    {
        join.open(tableCtx, tableEOS);
    }
    join.close(tableCtx, tableEOS);
    EXPECT_FALSE(streamGate.isBlocked());
    if (streamCloseOrder == StreamCloseOrder::AfterTableCompletion)
    {
        join.close(streamDataCtx, streamData);
    }
    join.terminate(lifecycleCtx);

    const MultiOriginWatermarkProcessor downstream({outputOrigin});
    size_t joinedRows = 0;
    for (const auto& buffer : pipeline.output)
    {
        joinedRows += buffer.getNumberOfTuples();
        if (buffer.getWatermark() == eos)
        {
            EXPECT_EQ(buffer.getNumberOfTuples(), tableEndOpens == TableEndOpens::AfterStreamEndCloses ? 1U : 0U);
        }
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

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, PublishesEOSWhenInputsCloseInReverseOrder)
{
    JoinExecution{}.checkCloseOrder(StreamCloseOrder::BeforeTableCompletion, TableEndOpens::BeforeStreamEnd);
}

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, PublishesEOSOnClosingBufferWhenTableEndOpensLast)
{
    JoinExecution{}.checkCloseOrder(StreamCloseOrder::BeforeTableCompletion, TableEndOpens::AfterStreamEndCloses);
}

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, JoinsStreamBufferExactlyOnceWhenTableCompletesBeforeEnqueue)
{
    JoinExecution{}.checkCloseOrder(StreamCloseOrder::AfterTableCompletion, TableEndOpens::BeforeStreamEnd);
}

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, PreservesIngestionTimesAndAdvancesWatermarkBeforeStreamEnd)
{
    JoinExecution run;
    const auto process = [&](OriginId origin, SequenceNumber sequence, Timestamp creationTime, Timestamp watermark)
    {
        auto buffer = run.pipeline.inputBuffer(origin, sequence, watermark);
        buffer.setCreationTimestampInMS(creationTime);
        RecordBuffer input{BorrowedNautilusBuffer::from(&buffer)};
        if (watermark != Timestamp{Timestamp::INFINITE_VALUE})
        {
            run.writeRow(input);
        }
        ExecutionContext ctx{&run.pipeline, &run.arena};
        run.join.open(ctx, input);
        run.join.close(ctx, input);
    };
    constexpr Timestamp first{100};
    constexpr Timestamp second{1100};
    constexpr Timestamp tableArrival{2000};
    constexpr Timestamp tableEnd{2200};
    constexpr Timestamp live{3100};
    constexpr SequenceNumber next{SequenceNumber::INITIAL + 1};
    process(run.streamOrigin, INITIAL_SEQ_NUMBER, first, first);
    process(run.streamOrigin, next, second, second);
    process(run.tableOrigin, INITIAL_SEQ_NUMBER, tableArrival, Timestamp{Timestamp::INVALID_VALUE});
    const auto& output = run.pipeline.output;
    for (const auto& buffer : output)
    {
        EXPECT_EQ(buffer.getNumberOfTuples(), 0);
        EXPECT_EQ(buffer.getWatermark(), Timestamp{Timestamp::INITIAL_VALUE});
    }

    const auto beforeRelease = output.size();
    process(run.tableOrigin, next, tableEnd, Timestamp{Timestamp::INFINITE_VALUE});
    ASSERT_EQ(output.size(), beforeRelease + 2);
    const auto& firstBatch = output.at(beforeRelease);
    EXPECT_EQ(firstBatch.getNumberOfTuples(), 1);
    EXPECT_EQ(firstBatch.getCreationTimestampInMS(), first);
    EXPECT_EQ(firstBatch.getWatermark(), Timestamp{Timestamp::INITIAL_VALUE});
    EXPECT_EQ(output.back().getNumberOfTuples(), 1);
    EXPECT_EQ(output.back().getCreationTimestampInMS(), second);
    EXPECT_EQ(output.back().getWatermark(), second);

    process(run.streamOrigin, SequenceNumber{SequenceNumber::INITIAL + 2}, live, live);
    EXPECT_EQ(output.back().getNumberOfTuples(), 1);
    EXPECT_EQ(output.back().getCreationTimestampInMS(), live);
    const MultiOriginWatermarkProcessor downstream({run.outputOrigin});
    for (const auto& buffer : output)
    {
        const auto update = downstream.updateWatermark(
            buffer.getWatermark(), {buffer.getSequenceNumber(), buffer.getChunkNumber(), buffer.isLastChunk()}, buffer.getOriginId());
        EXPECT_EQ(update.global, buffer.getWatermark());
    }
    EXPECT_EQ(downstream.getCurrentWatermark(), live);
    run.join.terminate(run.lifecycleCtx);
}

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, UsesConfiguredPageSizeForTableAndQueuedStreamRows)
{
    constexpr uint64_t bufferSize = 256;
    constexpr uint64_t tupleSize = 249;
    constexpr uint64_t pageSize = 258;
    const auto buffers = TestUtils::createBufferManager(bufferSize, TestUtils::pooledBufferCountFor(bufferSize));
    const NestedLoopStreamTableJoinOperatorHandler handler{OriginId{3}, {OriginId{1}}, {OriginId{2}}, pageSize};
    for (const uint64_t inlineRows : {0U, 1U})
    {
        const auto batch = handler.createRowBatch(*buffers, tupleSize, inlineRows);
        const auto rows = PagedVector::load(batch);
        EXPECT_EQ(rows.getPageBufferSize(), pageSize);
        EXPECT_EQ(rows.getPageCapacity(), 1U);
    }
}

TEST_F(NestedLoopStreamTableJoinPhysicalOperatorTest, HoldsStreamButNotSharedTableSourceUntilStop)
{
    const OriginId stream{1};
    const OriginId sharedSource{2};
    const OriginId table{3};
    const OriginId tableOnSharedSource{4};
    const OriginId outputOrigin{5};
    const std::vector sources{stream, sharedSource, table};
    JoinPipelineContext pipeline{
        sources,
        {.sourcesOfOrigins = {{tableOnSharedSource, {sharedSource}}, {outputOrigin, sources}},
         .inputsOfOrigins = {{outputOrigin, {stream, sharedSource, table, tableOnSharedSource}}}}};
    NestedLoopStreamTableJoinOperatorHandler handler{outputOrigin, {stream, sharedSource}, {table, tableOnSharedSource}, BUFFER_SIZE};

    handler.start(pipeline);
    EXPECT_FALSE(pipeline.backpressure.getListener(table).isBlocked());
    EXPECT_TRUE(
        handler.tryCompleteTable(Timestamp{Timestamp::INFINITE_VALUE}, {INITIAL_SEQ_NUMBER, INITIAL_CHUNK_NUMBER, true}, table).empty());
    EXPECT_FALSE(handler.isTableComplete());
    EXPECT_TRUE(pipeline.backpressure.getListener(stream).isBlocked());
    EXPECT_FALSE(pipeline.backpressure.getListener(sharedSource).isBlocked());

    handler.stop(QueryTerminationType::Failure, pipeline);
    EXPECT_FALSE(pipeline.backpressure.getListener(stream).isBlocked());
}
}
}
