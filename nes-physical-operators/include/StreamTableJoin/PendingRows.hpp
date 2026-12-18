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

#include <functional>
#include <memory>

#include <Identifiers/Identifiers.hpp>
#include <Interface/BTree/BTreeRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Time/Timestamp.hpp>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>
#include <val_bool.hpp>

namespace NES
{

/// Pending stream rows of a stream-table join: B-tree entries [timestamp, origin, sequence number, stream row], ordered by
/// timestamp. Origin and sequence number are those of the stream buffer the row came from: its release is emitted under them.
struct PendingRowsLayout
{
    std::shared_ptr<BTreeTupleLayout> entryLayout;
    /// The leading timestamp only; the comparator reads entries through it.
    std::shared_ptr<BTreeTupleLayout> sortKeyLayout;
};

/// Names of the timestamp, origin and sequence number fields in front of a pending row.
const Record::RecordFieldIdentifier& pendingTimestampField();
const Record::RecordFieldIdentifier& pendingOriginField();
const Record::RecordFieldIdentifier& pendingSequenceField();

std::shared_ptr<BTreeComparator>
createPendingRowsComparator(CompilationContext& compilationContext, const PendingRowsLayout& layout, OperatorId operatorId);

/// Adds `row` (it gains the timestamp, origin and sequence fields) to the pending rows; origin, sequence number and watermark come from
/// the stream buffer in `executionCtx`. Expects the handler lock to be held.
void appendPendingRow(
    ExecutionContext& executionCtx,
    OperatorHandlerId operatorHandlerId,
    const PendingRowsLayout& layout,
    const BTreeComparator& comparator,
    Record& row,
    const nautilus::val<Timestamp>& timestamp);

/// Calls `probe` on every pending row that `watermark` makes final (all rows with `releaseAll`); the others stay pending. The pending rows
/// are kept by the join's StreamTableJoinOperatorHandler. Expects the handler lock to be held.
/// The released rows are emitted under the origin and sequence number of their stream buffer: each run of rows with the same origin and
/// sequence number is one emission, between `openGroup` and `closeGroup` (which open and close the operators after the join), with
/// origin, sequence number, watermark, chunk number and last-chunk flag set in `executionCtx`.
void releasePendingRows(
    ExecutionContext& executionCtx,
    OperatorHandlerId operatorHandlerId,
    const PendingRowsLayout& layout,
    const BTreeComparator& comparator,
    const nautilus::val<Timestamp>& watermark,
    const nautilus::val<bool>& releaseAll,
    const std::function<void(const Record&, const nautilus::val<Timestamp>&)>& probe,
    const std::function<void()>& openGroup,
    const std::function<void()>& closeGroup);

/// Sets chunk number and last-chunk flag of the emission that closes the stream buffer's own invocation (see
/// StreamTableJoinOperatorHandler::closeStreamChunk). Origin, sequence number and watermark stay those of the stream buffer.
void setStreamChunkForClose(ExecutionContext& executionCtx, OperatorHandlerId operatorHandlerId, RecordBuffer& recordBuffer);

}
