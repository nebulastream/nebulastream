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

#include <Codecs/Decoder.hpp>
#include <Runtime/TupleBuffer.hpp>

namespace NES
{

/// Runs two decoders as one: the output of the first is the input of the second.
/// A source thread runs one decoder, so a source whose bytes pass two decoders runs this one.
/// Example: a zstd decoder, then the input formatter that turns the decompressed CSV text into tuples.
///
/// The second decoder processes a buffer before the first one's emit returns, so no buffer waits between them.
class ChainedDecoder final : public Decoder
{
public:
    ChainedDecoder(std::unique_ptr<Decoder> first, std::unique_ptr<Decoder> second);

    void decode(const TupleBuffer& encoded, DecoderContext& context) override;

    /// The output of the first decoder's flush passes through the second decoder before that one is flushed.
    void flush(DecoderContext& context) override;

private:
    std::unique_ptr<Decoder> first;
    std::unique_ptr<Decoder> second;
};

}
