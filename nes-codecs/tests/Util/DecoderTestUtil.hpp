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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <Codecs/Decoder.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>

namespace NES::DecoderTest
{

/// Small buffers, so that one decode call fills several of them.
constexpr uint32_t BUFFER_SIZE = 4096;

/// Stands in for the source thread: hands out buffers from its own pool and collects the decoded bytes in stream order.
class CollectingContext final : public DecoderContext
{
public:
    CollectingContext()
        : bufferManager(
              BufferManager::create(
                  1024UL * BUFFER_SIZE, 0.5, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>()))
    {
    }

    TupleBuffer allocateBuffer() override { return bufferManager->getBufferBlocking(); }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferProvider() const override { return bufferManager; }

    void emit(TupleBuffer decoded) override
    {
        const auto bytes = decoded.getAvailableMemoryArea<std::byte>().first(decoded.getNumberOfTuples());
        output.insert(output.end(), bytes.begin(), bytes.end());
    }

    /// Copies the encoded bytes into a source buffer, as a source would have read them.
    TupleBuffer sourceBuffer(std::span<const std::byte> encoded)
    {
        auto buffer = bufferManager->getBufferBlocking();
        INVARIANT(encoded.size() <= buffer.getBufferSize(), "A source reads at most one buffer of {} bytes at a time", BUFFER_SIZE);
        std::ranges::copy(encoded, buffer.getAvailableMemoryArea<std::byte>().begin());
        buffer.setNumberOfTuples(encoded.size());
        return buffer;
    }

    std::vector<std::byte> output;

private:
    std::shared_ptr<BufferManager> bufferManager;
};

/// Decodes a stream that a source reads in pieces of chunkSize bytes, then flushes the decoder.
inline std::vector<std::byte> decodeInChunks(Decoder& decoder, std::span<const std::byte> encoded, size_t chunkSize)
{
    CollectingContext context;
    for (size_t offset = 0; offset < encoded.size(); offset += chunkSize)
    {
        decoder.decode(context.sourceBuffer(encoded.subspan(offset, std::min(chunkSize, encoded.size() - offset))), context);
    }
    decoder.flush(context);
    return std::move(context.output);
}

/// CSV rows with varying lengths, which compress well but not to nothing: `0,row 0,0\n1,row 1,7\n...`.
inline std::vector<std::byte> csvRows(size_t numberOfRows)
{
    std::string text;
    for (size_t row = 0; row < numberOfRows; ++row)
    {
        text += std::to_string(row) + ",row " + std::to_string(row) + "," + std::to_string(row * 7 % 1000) + "\n";
    }
    const auto* bytes = reinterpret_cast<const std::byte*>(text.data()); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    return {bytes, bytes + text.size()};
}

}
