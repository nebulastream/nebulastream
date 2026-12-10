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

#include <mutex>
#include <optional>

#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Lets the buffers of one source through one at a time, in (sequence, chunk) order. A buffer that may not enter returns
/// to the query engine, which repeats it later, like a buffer that the SequenceShredder cannot take yet. No worker blocks.
class StreamOrderGate
{
public:
    /// The caller holds the gate until 'leave'.
    [[nodiscard]] bool tryEnter(const TupleBuffer& buffer)
    {
        const std::scoped_lock lock(mutex);
        if (held.has_value() or buffer.getSequenceNumber().getRawValue() != nextSequenceNumber
            or buffer.getChunkNumber().getRawValue() != nextChunkNumber)
        {
            return false;
        }
        held = Held{.sequenceNumber = nextSequenceNumber, .chunkNumber = nextChunkNumber, .lastChunk = buffer.isLastChunk()};
        return true;
    }

    void leave()
    {
        const std::scoped_lock lock(mutex);
        INVARIANT(held.has_value(), "Only the worker that entered the gate leaves it");
        if (held->lastChunk)
        {
            nextSequenceNumber = held->sequenceNumber + 1;
            nextChunkNumber = INITIAL_CHUNK_NUMBER.getRawValue();
        }
        else
        {
            nextChunkNumber = held->chunkNumber + 1;
        }
        held.reset();
    }

private:
    struct Held
    {
        SequenceNumber::Underlying sequenceNumber;
        ChunkNumber::Underlying chunkNumber;
        bool lastChunk;
    };

    std::mutex mutex;
    SequenceNumber::Underlying nextSequenceNumber = INITIAL_SEQ_NUMBER.getRawValue();
    ChunkNumber::Underlying nextChunkNumber = INITIAL_CHUNK_NUMBER.getRawValue();
    std::optional<Held> held;
};

}
