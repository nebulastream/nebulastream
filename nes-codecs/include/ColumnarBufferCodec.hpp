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
#include <cstdint>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <InternalDecoder.hpp>
#include <InternalEncoder.hpp>

namespace NES
{

/// Maps a DataType to the identifier of the encoder/decoder pair used for all fields of that type. Types without an entry are not encoded.
using CodecConfig = std::unordered_map<DataType::Type, std::string>;

/// Parses a codec configuration of the form "INT64:RLE,UINT32:RLE" (case-insensitive). Throws on unknown data types or codec.
CodecConfig parseCodecPerDataType(std::string_view configuration);

/// Encodes the columns of a columnar tuple buffer for transfer (e.g., by the NetworkSink) and decodes them back (e.g., by the
/// NetworkSource). Encoder and decoder side must be constructed with the same column types and codecs.
///
/// Encoded format: [codec-header 0]...[codec-header n][column 0]...[column n]
/// Columns are packed back-to-back without padding.
/// A column is stored uncompressed if it has no codec assigned or if encoding did not reduce its size.
///
/// Even in the worst case scenario that every column does not benefit from its codec,
/// they are at least stored back-to-back in the resulting buffer, which is an improvement compared to the fixed offset representation
/// columnar buffers have internally.
class ColumnarBufferCodec
{
public:
    ColumnarBufferCodec(const std::vector<DataType>& columnTypes, const CodecConfig& codecPerDataType);

    /// True if at least one column has a codec. If not, encoding only removes the gaps between columns.
    [[nodiscard]] bool hasCodec() const { return anyCodec; }

    /// Encodes the first numberOfTuples records of the columnar buffer into scratch (grown if needed, never shrunk) and returns
    /// the encoded bytes as span over scratch memory.
    std::span<const uint8_t> encode(std::span<const uint8_t> buffer, size_t numberOfTuples, std::vector<uint8_t>& scratch) const;

    /// Decodes the bytes of encoded into buffer.
    /// Buffer must point to enough allocated memory for numberOfTuples decoded tuples.
    void decode(std::span<const uint8_t> encoded, size_t numberOfTuples, std::span<uint8_t> buffer) const;

private:
    struct ColumnHeader
    {
        /// Set by Encoder, Codec-Specific
        uint64_t metadata;
        /// Size of encoded column
        uint32_t sizeInBytes;
        /// 1 if column was not encoded
        uint32_t isRaw;
    };

    struct Column
    {
        /// Size of a single value of this column
        size_t slotSize;
        /// Sum of the slot sizes of all previous columns. slotSizePrefix * tuple buffer capacity = offset of this column within buffer.
        size_t slotSizePrefix;
        /// No codec for this column -> encoder and decoder are nullptr
        std::shared_ptr<InternalEncoder> encoder;
        std::shared_ptr<InternalDecoder> decoder;
    };

    std::vector<Column> columns;
    size_t tupleSize = 0;
    bool anyCodec = false;
};

}
