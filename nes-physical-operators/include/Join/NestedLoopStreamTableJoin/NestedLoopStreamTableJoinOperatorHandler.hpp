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

#pragma once

#include <atomic>
#include <cstdint>
#include <mutex>
#include <optional>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Time/Timestamp.hpp>
#include <Watermark/MultiOriginWatermarkProcessor.hpp>
#include <BackpressureManager.hpp>

namespace NES
{
class AbstractBufferProvider;
class PipelineExecutionContext;

class NestedLoopStreamTableJoinOperatorHandler final : public OperatorHandler
{
public:
    NestedLoopStreamTableJoinOperatorHandler(
        OriginId outputOriginId, std::vector<OriginId> streamOrigins, std::vector<OriginId> tableOrigins, uint64_t pageSize);
    ~NestedLoopStreamTableJoinOperatorHandler() override;

    void start(PipelineExecutionContext& pipelineExecutionContext) override;
    void stop(QueryTerminationType terminationType, PipelineExecutionContext& pipelineExecutionContext) override;

    TupleBuffer createRowBatch(AbstractBufferProvider& bufferProvider, uint64_t tupleSize, uint64_t inlineRows) const;
    TupleBuffer& tablePartition(WorkerThreadId worker, AbstractBufferProvider& bufferProvider, uint64_t tupleSize);
    [[nodiscard]] const TupleBuffer* getCompleteTable() const;
    [[nodiscard]] bool isTableComplete() const;
    [[nodiscard]] bool tryQueueStreamBatch(TupleBuffer& batch);
    [[nodiscard]] std::vector<TupleBuffer> tryCompleteTable(Timestamp watermark, SequenceData sequenceData, OriginId originId);
    [[nodiscard]] bool isTableOrigin(OriginId originId) const;

    struct OutputProgress
    {
        uint64_t sequence;
        uint64_t watermark;
    };

    [[nodiscard]] OutputProgress beginOutput();

    enum class WatermarkPlacement : uint8_t
    {
        None,
        DataBuffer,
        EmptyBuffer,
    };

    struct PublishedWatermark
    {
        WatermarkPlacement placement{WatermarkPlacement::None};
        uint64_t sequence{};
        uint64_t watermark{};
    };

    [[nodiscard]] PublishedWatermark
    publishOutputWatermark(Timestamp watermark, SequenceData sequenceData, OriginId originId, SequenceNumber closingOutputSequence);

private:
    [[nodiscard]] Timestamp inputWatermark(Timestamp watermark, OriginId originId) const;

    std::mutex stateMutex;
    std::vector<std::optional<TupleBuffer>> tablePartitions;
    std::optional<TupleBuffer> tableBuffer;
    std::vector<TupleBuffer> pendingBatches;
    const OriginId outputOriginId;
    const std::vector<OriginId> streamOrigins;
    const std::vector<OriginId> tableOrigins;
    const uint64_t pageSize;
    std::optional<InternalBackpressureVoter> tableLoadVoter;
    MultiOriginWatermarkProcessor tableWatermarks;
    MultiOriginWatermarkProcessor outputWatermarks;
    std::atomic<bool> tableComplete{false};
    uint64_t nextOutputSequence{SequenceNumber::INITIAL};
    Timestamp publishedOutputWatermark{Timestamp::INITIAL_VALUE};
};
}
