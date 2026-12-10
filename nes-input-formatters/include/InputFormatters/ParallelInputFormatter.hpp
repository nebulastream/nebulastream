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
#include <ostream>
#include <utility>
#include <vector>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Arena.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatIndexer.hpp>
#include <InputFormatter.hpp>
#include <SequenceShredder.hpp>
#include <val.hpp>

namespace NES
{

/// Defined in ParallelInputFormatter.cpp. Intentionally opaque to external TUs: only the member functions of ParallelInputFormatter
/// (whose bodies live in that .cpp) need the full definition.
struct IndexPhaseResult;

/// PARALLEL execution: formats the raw buffers of a source concurrently and in any order.
/// The only point of synchronization is a call to the SequenceShredder data structure, which determines which buffers the formatter
/// needs to process (resolving tuples that span multiple raw buffers).
/// The QueryEngine concurrently executes the pipeline of the formatter. Thus, even if the source writes its buffers to the task queue
/// sequentially, the QueryEngine may still execute them in any order.
class ParallelInputFormatter final : public InputFormatter
{
public:
    ParallelInputFormatter(
        std::unique_ptr<InputFormatIndexer> inputFormatIndexer,
        std::shared_ptr<TupleBufferRef> memoryProvider,
        std::vector<Record::RecordFieldIdentifier> parsedFields)
        : InputFormatter(std::move(inputFormatIndexer), std::move(memoryProvider), std::move(parsedFields))
        , sequenceShredder(std::make_unique<SequenceShredder>())
    {
    }

    /// Relies on static thread_local member variables to 'bridge' the result of the indexing phase to 'readBuffer'.
    [[nodiscard]] nautilus::val<bool> indexBuffer(const RecordBuffer& recordBuffer, const ArenaRef& arenaRef) const override;
    void readBuffer(
        ExecutionContext& executionCtx,
        const RecordBuffer& recordBuffer,
        const std::function<void(ExecutionContext& executionCtx, Record& record)>& executeChild) override;
    std::ostream& toString(std::ostream& os) const override;

private:
    std::unique_ptr<SequenceShredder> sequenceShredder;
};

}
