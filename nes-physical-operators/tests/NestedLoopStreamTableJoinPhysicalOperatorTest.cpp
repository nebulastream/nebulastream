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
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Join/NestedLoopStreamTableJoin/NestedLoopStreamTableJoinOperatorHandler.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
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
#include <BaseUnitTest.hpp>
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
    bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
    {
        output.emplace_back(buffer);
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
        std::make_shared<NestedLoopStreamTableJoinOperatorHandler>(std::vector{tableOrigin}, std::vector{streamOrigin, tableOrigin}));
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
        outputOrigin};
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

}
}
