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

#include <SequentialInputFormatter.hpp>

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <ostream>
#include <string_view>
#include <utility>
#include <vector>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatIndexer.hpp>
#include <RawBufferIndex.hpp>
#include <StreamOrderGate.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

/// Only the worker that holds the gate uses the state, so it needs no synchronization of its own.
struct SequentialFormattingState
{
    StreamOrderGate gate;
    /// The bytes of the tuple that the previous buffers left unfinished. Holds the current buffer as well, while it continues such a tuple.
    std::vector<char> unfinishedTuple;
    /// The bytes that the index of the current buffer refers to: the current buffer itself, or 'unfinishedTuple'.
    std::string_view indexedBytes;
    bool indexesUnfinishedTuple = false;
    bool endOfStream = false;
    TupleStartIndex index{.rawBufferIndex = nullptr, .sizeOfCompleteTuples = 0};
    /// An index of the indexer's type, on which the tracing of 'readBuffer' dispatches 'hasNext' and 'readSpanningRecord'.
    std::unique_ptr<RawBufferIndex> indexForTracing;
};

namespace
{
/// False if the buffer may not enter the gate yet, so that the query engine repeats it.
bool indexFromTupleStartProxy(const TupleBuffer* tupleBuffer, const InputFormatIndexer* indexer, SequentialFormattingState* state)
{
    if (not state->gate.tryEnter(*tupleBuffer))
    {
        return false;
    }
    const std::string_view bytes{tupleBuffer->getAvailableMemoryArea<char>().data(), tupleBuffer->getNumberOfTuples()};
    state->endOfStream = endsStream(*tupleBuffer);
    state->indexesUnfinishedTuple = not state->unfinishedTuple.empty() or state->endOfStream;
    if (state->indexesUnfinishedTuple)
    {
        state->unfinishedTuple.insert(state->unfinishedTuple.end(), bytes.begin(), bytes.end());
        if (state->endOfStream and not state->unfinishedTuple.empty())
        {
            /// The end of the stream ends the last tuple, so the formatter completes it with a tuple delimiter.
            const auto delimiter = indexer->getTupleDelimitingBytes();
            state->unfinishedTuple.insert(state->unfinishedTuple.end(), delimiter.begin(), delimiter.end());
        }
        state->indexedBytes = std::string_view{state->unfinishedTuple.data(), state->unfinishedTuple.size()};
    }
    else
    {
        state->indexedBytes = bytes;
    }
    state->index = indexer->indexFromTupleStart(state->indexedBytes);
    INVARIANT(
        state->index.sizeOfCompleteTuples <= state->indexedBytes.size(),
        "The complete tuples take {} bytes, but the indexer got only {}",
        state->index.sizeOfCompleteTuples,
        state->indexedBytes.size());
    if (state->endOfStream and state->index.sizeOfCompleteTuples != state->indexedBytes.size())
    {
        throw CannotFormatSourceData(
            "The stream ended inside a tuple: {} bytes after the last tuple do not form a tuple",
            state->indexedBytes.size() - state->index.sizeOfCompleteTuples);
    }
    return true;
}

RawBufferIndex* getRawBufferIndexProxy(const SequentialFormattingState* state)
{
    return state->index.rawBufferIndex.get();
}

int8_t* getIndexedBytesProxy(const SequentialFormattingState* state)
{
    return reinterpret_cast<int8_t*>(const_cast<char*>(state->indexedBytes.data())); /// NOLINT(cppcoreguidelines-pro-type-const-cast)
}

void keepUnfinishedTupleProxy(SequentialFormattingState* state)
{
    const auto sizeOfCompleteTuples = state->index.sizeOfCompleteTuples;
    if (state->indexesUnfinishedTuple)
    {
        state->unfinishedTuple.erase(
            state->unfinishedTuple.begin(), state->unfinishedTuple.begin() + static_cast<std::ptrdiff_t>(sizeOfCompleteTuples));
    }
    else
    {
        const auto rest = state->indexedBytes.substr(sizeOfCompleteTuples);
        state->unfinishedTuple.assign(rest.begin(), rest.end());
    }
    state->indexedBytes = {};
    state->index = TupleStartIndex{.rawBufferIndex = nullptr, .sizeOfCompleteTuples = 0};
    state->gate.leave();
}
}

SequentialInputFormatter::SequentialInputFormatter(
    std::unique_ptr<InputFormatIndexer> inputFormatIndexer,
    std::shared_ptr<TupleBufferRef> memoryProvider,
    std::vector<Record::RecordFieldIdentifier> parsedFields)
    : InputFormatter(std::move(inputFormatIndexer), std::move(memoryProvider), std::move(parsedFields))
    , state(std::make_unique<SequentialFormattingState>())
{
    /// Created once: in interpreted execution, every worker runs 'indexBuffer', also the ones that the gate turns away.
    state->indexForTracing = this->inputFormatIndexer->indexFromTupleStart({}).rawBufferIndex;
}

SequentialInputFormatter::~SequentialInputFormatter() = default;
SequentialInputFormatter::SequentialInputFormatter(SequentialInputFormatter&&) noexcept = default;

nautilus::val<bool> SequentialInputFormatter::indexBuffer(const RecordBuffer& recordBuffer, const ArenaRef&) const
{
    return nautilus::invoke(
        indexFromTupleStartProxy,
        recordBuffer.getReference(),
        nautilus::val<const InputFormatIndexer*>(inputFormatIndexer.get()),
        nautilus::val<SequentialFormattingState*>(state.get()));
}

void SequentialInputFormatter::readBuffer(
    ExecutionContext& executionCtx,
    const RecordBuffer&,
    const std::function<void(ExecutionContext& executionCtx, Record& record)>& executeChild)
{
    const nautilus::val<SequentialFormattingState*> stateVal(state.get());
    const nautilus::val<RawBufferIndex*> rawBufferIndex = nautilus::invoke(getRawBufferIndexProxy, stateVal);
    const nautilus::val<int8_t*> indexedBytes = nautilus::invoke(getIndexedBytesProxy, stateVal);

    nautilus::val<uint64_t> recordIndex = 0;
    while (state->indexForTracing->hasNext(recordIndex, rawBufferIndex))
    {
        auto record = state->indexForTracing->readSpanningRecord(
            projections,
            indexedBytes,
            recordIndex,
            *inputFormatIndexer,
            rawBufferIndex,
            *memoryProvider,
            executionCtx.pipelineMemoryProvider.arena);
        executeChild(executionCtx, record);
        recordIndex += 1;
    }
    nautilus::invoke(keepUnfinishedTupleProxy, stateVal);
}

std::ostream& SequentialInputFormatter::toString(std::ostream& os) const
{
    return os << "SequentialInputFormatter(inputFormatIndexer: " << *inputFormatIndexer << ")\n";
}

}
