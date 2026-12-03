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

#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>

namespace NES
{

/// The source thread's side of a decoder: where buffers for decoded output come from and where they go.
class DecoderContext
{
public:
    DecoderContext() = default;
    virtual ~DecoderContext() = default;
    DecoderContext(const DecoderContext&) = delete;
    DecoderContext& operator=(const DecoderContext&) = delete;
    DecoderContext(DecoderContext&&) = delete;
    DecoderContext& operator=(DecoderContext&&) = delete;

    /// An empty buffer from the source's pool.
    /// Waits until one is free; if a stop is requested meanwhile, it throws, which ends the current decode call.
    [[nodiscard]] virtual TupleBuffer allocateBuffer() = 0;

    /// Passes decoded output on, in stream order: to the next decoder of a chain, or into the query.
    /// Waits for space in the query; if a stop is requested meanwhile, it throws, which ends the current decode call.
    virtual void emit(TupleBuffer decoded) = 0;

    /// The pool that the source's buffers come from, for a decoder that also needs buffers of other sizes.
    /// A compiled pipeline needs it for its arena and for the variable-sized values of its output.
    [[nodiscard]] virtual std::shared_ptr<AbstractBufferProvider> getBufferProvider() const = 0;
};

/// Converts encoded input into decoded output that a following decoder, a function or an operator processes.
/// Examples: zstd frames into the CSV text they compress, or CSV text into tuples of a memory layout.
///
/// A decoder runs sequentially: one thread calls it, in stream order, which is the order in which the source read the bytes.
/// It may keep state across calls (a frame that spans buffers, a cipher's position) without synchronization.
/// Unlike the input formatters, which run in parallel on the worker threads, it needs no structure that restores the order
/// of buffers, such as the SequenceShredder.
///
/// A buffer of bytes stores its number of bytes as its number of tuples.
/// Undecodable input throws CannotDecodeSourceData, which fails the query.
class Decoder
{
public:
    Decoder() = default;
    virtual ~Decoder() = default;
    Decoder(const Decoder&) = delete;
    Decoder& operator=(const Decoder&) = delete;
    Decoder(Decoder&&) = delete;
    Decoder& operator=(Decoder&&) = delete;

    /// Decodes the next part of the stream and emits every output buffer that is complete.
    virtual void decode(const TupleBuffer& encoded, DecoderContext& context) = 0;

    /// The encoded stream has ended: emits the output that the decoder still holds.
    /// Throws if the stream ended inside an encoded unit, e.g. a truncated frame.
    virtual void flush(DecoderContext& context) = 0;
};

}
