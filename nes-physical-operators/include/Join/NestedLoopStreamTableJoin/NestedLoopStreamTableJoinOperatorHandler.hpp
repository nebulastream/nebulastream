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

#include <cstdint>
#include <memory>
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

namespace NES
{
class AbstractBufferProvider;
class PipelineExecutionContext;
class RefreshableFileTable;

class NestedLoopStreamTableJoinOperatorHandler final : public OperatorHandler
{
public:
    NestedLoopStreamTableJoinOperatorHandler(
        std::vector<OriginId> tableOrigins, const std::vector<OriginId>& inputOrigins, std::shared_ptr<RefreshableFileTable> fileTable);
    ~NestedLoopStreamTableJoinOperatorHandler() override;

    void start(PipelineExecutionContext& pipelineExecutionContext) override;
    void stop(QueryTerminationType terminationType, PipelineExecutionContext& pipelineExecutionContext) override;

    void lock();
    void unlock();

    [[nodiscard]] TupleBuffer pinFileTable(PipelineExecutionContext& ctx);
    TupleBuffer* getOrCreateTableBuffer(AbstractBufferProvider* bufferProvider, uint64_t tupleSize);
    TupleBuffer* getOrCreatePendingBuffer(AbstractBufferProvider* bufferProvider, uint64_t tupleSize);
    [[nodiscard]] TupleBuffer* getPendingBuffer();
    void clearPendingBuffer();

    [[nodiscard]] bool updateTableCompletion(Timestamp watermark, SequenceData sequenceData, OriginId originId);
    [[nodiscard]] SequenceNumber
    publishOutputWatermark(Timestamp watermark, SequenceData sequenceData, OriginId originId, SequenceNumber closingOutputSequence);
    [[nodiscard]] Timestamp getPublishedOutputWatermark() const;
    [[nodiscard]] bool isTableComplete() const;
    [[nodiscard]] bool isTableOrigin(OriginId originId) const;
    [[nodiscard]] SequenceNumber reserveOutputSequence();

private:
    [[nodiscard]] Timestamp inputWatermark(Timestamp watermark, OriginId originId) const;

    std::shared_ptr<RefreshableFileTable> fileTable;
    std::recursive_mutex stateMutex;
    std::optional<TupleBuffer> tableBuffer;
    std::optional<TupleBuffer> pendingBuffer;
    std::vector<OriginId> tableOrigins;
    MultiOriginWatermarkProcessor tableWatermarks;
    MultiOriginWatermarkProcessor outputWatermarks;
    bool tableComplete{false};
    uint64_t nextOutputSequence{SequenceNumber::INITIAL};
    Timestamp publishedOutputWatermark{Timestamp::INITIAL_VALUE};
};
}
