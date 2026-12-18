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

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NESStrongTypeRef.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Time/Timestamp.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{
class CompilationContext;

class NestedLoopStreamTableJoinPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    NestedLoopStreamTableJoinPhysicalOperator(
        OperatorHandlerId operatorHandlerId,
        PhysicalFunction joinFunction,
        std::shared_ptr<TupleBufferRef> streamInputBufferRef,
        std::shared_ptr<TupleBufferRef> tableInputBufferRef,
        std::shared_ptr<PagedVectorTupleLayout> streamTupleLayout,
        std::shared_ptr<PagedVectorTupleLayout> tableTupleLayout,
        std::vector<Record::RecordFieldIdentifier> streamPredicateFields,
        std::vector<Record::RecordFieldIdentifier> tablePredicateFields,
        OriginId outputOriginId);

    void setup(ExecutionContext& executionCtx, CompilationContext& compilationContext) const override;
    void terminate(ExecutionContext& executionCtx) const override;
    void open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const override;
    void close(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const override;

    [[nodiscard]] std::string describe() const override;
    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

private:
    void probeStreamRecord(ExecutionContext& executionCtx, const PagedVectorRef& tableState, const Record& streamRecord) const;
    void
    emitJoinedRecord(ExecutionContext& executionCtx, const Record& streamRecord, const Record& streamPredicate, Record& tableRecord) const;
    void probeBatch(ExecutionContext& executionCtx, const PagedVectorRef& streamBatch) const;
    void probeReleasedBatches(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const;
    void emitOutputWatermark(
        const ExecutionContext& executionCtx,
        const nautilus::val<SequenceNumber>& sequence,
        const nautilus::val<Timestamp>& watermark) const;

    OperatorHandlerId operatorHandlerId;
    PhysicalFunction joinFunction;
    std::shared_ptr<TupleBufferRef> streamInputBufferRef;
    std::shared_ptr<TupleBufferRef> tableInputBufferRef;
    std::shared_ptr<PagedVectorTupleLayout> streamTupleLayout;
    std::shared_ptr<PagedVectorTupleLayout> tableTupleLayout;
    std::vector<Record::RecordFieldIdentifier> streamInputFields;
    std::vector<Record::RecordFieldIdentifier> tableInputFields;
    std::vector<Record::RecordFieldIdentifier> streamPredicateFields;
    std::vector<Record::RecordFieldIdentifier> tablePredicateFields;
    OriginId outputOriginId;
    std::optional<PhysicalOperator> child;
};

}
