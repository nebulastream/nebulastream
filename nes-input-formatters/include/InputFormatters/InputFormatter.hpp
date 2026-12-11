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
#include <functional>
#include <memory>
#include <ostream>
#include <utility>
#include <vector>

#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Time/Timestamp.hpp>
#include <Arena.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatIndexer.hpp>
#include <val.hpp>

namespace NES
{
/// The type that all formatters use to represent indexes to fields.
using FieldIndex = uint32_t;

/// The end of the stream also ends the last tuple, even without a tuple delimiter after it.
inline bool endsStream(const TupleBuffer& buffer)
{
    return buffer.getWatermark() == Timestamp(Timestamp::INFINITE_VALUE);
}

/// Parses the raw buffers of one source into records: 'indexBuffer' finds the tuples, 'readBuffer' reads them.
class InputFormatter
{
public:
    virtual ~InputFormatter() = default;
    InputFormatter(const InputFormatter&) = delete;
    InputFormatter& operator=(const InputFormatter&) = delete;
    InputFormatter(InputFormatter&&) = default;
    InputFormatter& operator=(InputFormatter&&) = delete;

    /// Executes the first phase, which indexes a (raw) buffer enabling the second phase, which calls 'readBuffer()' to read specific
    /// records/fields within the (raw) buffer. Returns false if the pipeline must repeat the buffer later.
    [[nodiscard]] virtual nautilus::val<bool> indexBuffer(const RecordBuffer& recordBuffer, const ArenaRef& arenaRef) const = 0;

    /// Executes the second phase, which iterates over a (raw) buffer, reading specific records and fields from a (raw) buffer
    virtual void readBuffer(
        ExecutionContext& executionCtx,
        const RecordBuffer& recordBuffer,
        const std::function<void(ExecutionContext& executionCtx, Record& record)>& executeChild) = 0;

    virtual std::ostream& toString(std::ostream& os) const = 0;

protected:
    InputFormatter(
        std::unique_ptr<InputFormatIndexer> inputFormatIndexer,
        std::shared_ptr<TupleBufferRef> memoryProvider,
        std::vector<Record::RecordFieldIdentifier> parsedFields)
        : inputFormatIndexer(std::move(inputFormatIndexer)), projections(std::move(parsedFields)), memoryProvider(std::move(memoryProvider))
    {
    }

    std::unique_ptr<InputFormatIndexer> inputFormatIndexer;
    std::vector<Record::RecordFieldIdentifier> projections;
    std::shared_ptr<TupleBufferRef> memoryProvider;
};

}
