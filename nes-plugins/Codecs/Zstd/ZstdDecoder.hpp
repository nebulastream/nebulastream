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

#include <Codecs/Decoder.hpp>
#include <Runtime/TupleBuffer.hpp>

using ZSTD_DCtx = struct ZSTD_DCtx_s;

namespace NES
{

/// Decompresses zstd frames, which may span buffers and follow each other.
/// Corrupt input and a stream that ends inside a frame throw CannotDecodeSourceData.
class ZstdDecoder final : public Decoder
{
public:
    ZstdDecoder();
    ~ZstdDecoder() override;
    ZstdDecoder(const ZstdDecoder&) = delete;
    ZstdDecoder& operator=(const ZstdDecoder&) = delete;
    ZstdDecoder(ZstdDecoder&&) = delete;
    ZstdDecoder& operator=(ZstdDecoder&&) = delete;

    void decode(const TupleBuffer& encoded, DecoderContext& context) override;
    void flush(DecoderContext& context) override;

private:
    ZSTD_DCtx* decompressor;
    /// True between the first byte of a frame and its end: a stream that ends here is truncated.
    bool insideFrame = false;
};

}
