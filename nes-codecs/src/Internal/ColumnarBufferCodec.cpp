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

#include <ColumnarBufferCodec.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Util/Strings.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <InternalDecoderProvider.hpp>
#include <InternalDecoderRegistry.hpp>
#include <InternalEncoderProvider.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

CodecConfig parseCodecPerDataType(const std::string_view configuration)
{
    CodecConfig codecs;
    for (const auto entry : splitWithStringDelimiter<std::string_view>(configuration, ","))
    {
        const auto separator = entry.find(':');
        if (separator == std::string_view::npos)
        {
            throw InvalidConfigParameter("Codec configuration entry must be of the form TYPE:CODEC, got: {}", entry);
        }
        const auto typeName = trimWhiteSpaces(entry.substr(0, separator));
        const auto codecName = std::string{trimWhiteSpaces(entry.substr(separator + 1))};

        const auto type = magic_enum::enum_cast<DataType::Type>(toUpperCase(typeName));
        if (!type)
        {
            throw InvalidConfigParameter("Unknown data type in codec configuration: {}", typeName);
        }
        /// "None" has an encoder but no decoder, as such columns are sent raw.
        if (!InternalEncoderRegistry::instance().contains(codecName)
            || (toUpperCase(codecName) != "NONE" && !InternalDecoderRegistry::instance().contains(codecName)))
        {
            throw UnknownInternalCodec("No InternalEncoder/InternalDecoder pair registered for codec: {}", codecName);
        }
        codecs.insert_or_assign(*type, codecName);
    }
    return codecs;
}

ColumnarBufferCodec::ColumnarBufferCodec(const std::vector<DataType>& columnTypes, const CodecConfig& codecPerDataType)
{
    columns.reserve(columnTypes.size());
    for (const auto& type : columnTypes)
    {
        Column column{.slotSize = type.getSizeInBytesWithNull(), .slotSizePrefix = tupleSize, .encoder = nullptr, .decoder = nullptr};
        if (const auto it = codecPerDataType.find(type.type); it != codecPerDataType.end() && toUpperCase(it->second) != "NONE")
        {
            column.encoder = createInternalEncoder(type, it->second);
            column.decoder = createInternalDecoder(type, it->second);
            anyCodec = true;
        }
        tupleSize += column.slotSize;
        columns.emplace_back(std::move(column));
    }
}

std::span<const uint8_t>
ColumnarBufferCodec::encode(const std::span<const uint8_t> buffer, const size_t numberOfTuples, std::vector<uint8_t>& scratch) const
{
    const size_t capacity = buffer.size() / tupleSize;

    /// Allocate enough space so that in the worst outcome, the buffer does not overflow.
    const size_t headerSize = columns.size() * sizeof(ColumnHeader);
    size_t maxSize = headerSize;
    for (const auto& column : columns)
    {
        const size_t rawSize = numberOfTuples * column.slotSize;
        maxSize += column.encoder ? std::max(rawSize, column.encoder->getMaxEncodedColumnSizeInBytes(numberOfTuples)) : rawSize;
    }
    if (scratch.size() < maxSize)
    {
        scratch.resize(maxSize);
    }

    uint8_t* const out = scratch.data();
    size_t position = headerSize;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const auto& column = columns[i];
        const auto plainColumn = buffer.subspan(column.slotSizePrefix * capacity, numberOfTuples * column.slotSize);

        ColumnHeader header{.metadata = 0, .sizeInBytes = 0, .isRaw = 1};
        /// Write encoded column if codec for this column is provided and the compressed result is not larger than the raw column.
        if (column.encoder)
        {
            const auto result = column.encoder->encodeColumn(plainColumn, reinterpret_cast<int8_t*>(out + position));
            if (result.writtenBytes < plainColumn.size())
            {
                header = {.metadata = result.metadata, .sizeInBytes = static_cast<uint32_t>(result.writtenBytes), .isRaw = 0};
            }
        }
        if (header.isRaw != 0)
        {
            std::memcpy(out + position, plainColumn.data(), plainColumn.size());
            header.sizeInBytes = static_cast<uint32_t>(plainColumn.size());
        }
        /// Write header.
        std::memcpy(out + (i * sizeof(ColumnHeader)), &header, sizeof(ColumnHeader));
        position += header.sizeInBytes;
    }
    return {out, position};
}

void ColumnarBufferCodec::decode(const std::span<const uint8_t> encoded, const size_t numberOfTuples, const std::span<uint8_t> buffer) const
{
    const size_t capacity = buffer.size() / tupleSize;
    const size_t headerSize = columns.size() * sizeof(ColumnHeader);
    INVARIANT(numberOfTuples <= capacity, "Received more tuples ({}) than the buffer can hold ({})", numberOfTuples, capacity);
    INVARIANT(encoded.size() >= headerSize, "Encoded buffer ({}B) is smaller than its column headers ({}B)", encoded.size(), headerSize);

    size_t position = headerSize;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        const auto& column = columns[i];
        ColumnHeader header{};
        std::memcpy(&header, encoded.data() + (i * sizeof(ColumnHeader)), sizeof(ColumnHeader));
        INVARIANT(position + header.sizeInBytes <= encoded.size(), "Encoded column {} exceeds the received data", i);

        uint8_t* const destination = buffer.data() + (column.slotSizePrefix * capacity);
        const auto encodedColumn = encoded.subspan(position, header.sizeInBytes);
        if (header.isRaw != 0)
        {
            INVARIANT(encodedColumn.size() == numberOfTuples * column.slotSize, "Raw column {} has an unexpected size", i);
            std::memcpy(destination, encodedColumn.data(), encodedColumn.size());
        }
        else
        {
            INVARIANT(column.decoder != nullptr, "Column {} is encoded, but no decoder is configured", i);
            column.decoder->decodeColumn(encodedColumn, header.metadata, numberOfTuples, destination);
        }
        position += header.sizeInBytes;
    }
}

}
