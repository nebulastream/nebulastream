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

#include <cstddef>
#include <memory>
#include <optional>
#include <ostream>
#include <stop_token>
#include <variant>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Formatter.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Source is the interface for all sources that read data into TupleBuffers.
/// 'SourceThread' creates TupleBuffers and uses 'Source' to fill.
/// When 'fillTupleBuffer()' returns successfully, 'SourceThread' creates a new Task using the filled TupleBuffer.
class Source
{
public:
    class FillTupleBufferResult
    {
        explicit FillTupleBufferResult(size_t sizeInBytes) : result(Data{sizeInBytes}) { };
        FillTupleBufferResult() = default;

        struct EoS
        {
        };

        struct Data
        {
            size_t sizeInBytes;
        };

        std::variant<EoS, Data> result = EoS{};

    public:
        static FillTupleBufferResult eos() { return {}; }

        static FillTupleBufferResult withBytes(size_t sizeInBytes) { return FillTupleBufferResult{sizeInBytes}; }

        [[nodiscard]] bool isEoS() const { return std::holds_alternative<EoS>(result); }

        [[nodiscard]] size_t getNumberOfBytes() const { return std::get<Data>(result).sizeInBytes; }
    };

    Source() = default;
    virtual ~Source() = default;

    /// Read data from a source into a TupleBuffer, until the TupleBuffer is full (or a timeout is reached).
    /// @return the number of bytes read
    virtual FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) = 0;

    /// Whether the source brings its own buffers, so that 'SourceThread' calls 'nextBuffer' instead of handing it a buffer to fill.
    /// For sources whose data already is in buffers of their own, like decoded video frames.
    [[nodiscard]] virtual bool providesBuffers() const { return false; }

    /// The next buffer of a source that 'providesBuffers', with its number of tuples set; nullopt at the end of the stream.
    virtual std::optional<TupleBuffer> nextBuffer(const std::stop_token&)
    {
        throw NotImplemented("The source does not provide buffers of its own");
    }

    /// If applicable, opens a connection, e.g., a socket connection to get ready for data consumption.
    virtual void open(std::shared_ptr<AbstractBufferProvider> bufferProvider) = 0;
    /// If applicable, closes a connection, e.g., a socket connection.
    virtual void close() = 0;

    friend std::ostream& operator<<(std::ostream& out, const Source& source);

    [[nodiscard]] virtual bool addsMetadata() const { return false; }

    /// Whether the source-provided origin id identifies the logical origin of each buffer. Most sources are assigned
    /// exactly one origin during compilation. Multiplexing sources such as NetworkSource can carry buffers for several
    /// logical origins and must preserve the origin id encoded in each buffer.
    [[nodiscard]] virtual bool preservesBufferOriginId() const { return false; }

protected:
    /// Implemented by children of Source. Called by '<<'. Allows to use '<<' on abstract Source.
    [[nodiscard]] virtual std::ostream& toString(std::ostream& str) const = 0;
};

}

FMT_OSTREAM(NES::Source);
