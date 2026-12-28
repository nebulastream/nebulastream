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

#include <Internal/FORInternalDecoder.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include <DataTypes/DataType.hpp>
#include <Internal/DeltaCodecFormat.hpp>
#include <Internal/FORCodecFormat.hpp>
#include <ErrorHandling.hpp>
#include <InternalDecoderRegistry.hpp>

namespace NES
{

namespace
{
/// Inverse of encodeBlocks in FORInternalEncoder.cpp.
template <typename U>
size_t decodeBlocks(
    const std::span<const uint8_t> encoded, const size_t numberOfValues, const size_t blockSize, const bool nullable, uint8_t* const output)
{
    const size_t nullOffset = nullable ? 1 : 0;
    const size_t slotSize = sizeof(U) + nullOffset;
    const auto storeValue
        = [&](const size_t index, const U value) { std::memcpy(output + (index * slotSize) + nullOffset, &value, sizeof(U)); };

    size_t position = 0;
    size_t blockStart = 0;
    for (; blockStart < numberOfValues && position < encoded.size(); blockStart += blockSize)
    {
        const size_t blockEnd = std::min(numberOfValues, blockStart + blockSize);
        const size_t valuesInBlock = blockEnd - blockStart;

        const uint8_t offsetWidth = encoded[position++];
        INVARIANT(offsetWidth <= sizeof(U), "FOR offset width {} exceeds value width {}", offsetWidth, sizeof(U));
        const size_t bitmapSize = nullable ? DeltaCodec::nullBitmapSize(valuesInBlock) : 0;
        const size_t blockBytes = bitmapSize + sizeof(U) + (valuesInBlock * offsetWidth);
        INVARIANT(position + blockBytes <= encoded.size(), "FOR block starting at value {} exceeds the encoded column", blockStart);

        if (nullable)
        {
            /// Write the null bytes of the decoded values.
            const uint8_t* const bitmap = encoded.data() + position;
            for (size_t i = 0; i < valuesInBlock; ++i)
            {
                output[(blockStart + i) * slotSize] = (bitmap[i / 8] >> (i % 8)) & 1U;
            }
            position += bitmapSize;
        }

        U reference;
        std::memcpy(&reference, encoded.data() + position, sizeof(U));
        position += sizeof(U);
        for (size_t i = blockStart; i < blockEnd; ++i)
        {
            /// A width of 0 stores no offsets, so the constant block decodes to the reference.
            U offset = 0;
            std::memcpy(&offset, encoded.data() + position, offsetWidth);
            position += offsetWidth;
            storeValue(i, static_cast<U>(reference + offset));
        }
    }
    INVARIANT(position == encoded.size(), "FOR column has {} trailing bytes", encoded.size() - position);
    return std::min(blockStart, numberOfValues);
}
}

FORInternalDecoder::FORInternalDecoder(const DataType outputType) : outputType(outputType), valueWidth(FORCodec::getValueWidth(outputType))
{
}

void FORInternalDecoder::decodeColumn(
    const std::span<const uint8_t> encodedColumn, const uint64_t metadata, const size_t numberOfValues, uint8_t* const destination) const
{
    const auto blockSize = static_cast<size_t>(metadata);
    INVARIANT(blockSize > 0, "FOR column has an invalid block size of 0");
    const size_t decodedValues = DeltaCodec::dispatchValueWidth(
        valueWidth,
        [&]<typename U>(U) { return decodeBlocks<U>(encodedColumn, numberOfValues, blockSize, outputType.nullable, destination); });
    INVARIANT(decodedValues == numberOfValues, "FOR column decoded to {} values, expected {}", decodedValues, numberOfValues);
}

InternalDecoderRegistryReturnType FORInternalDecoder::provideDecoder(InternalDecoderRegistryArguments args)
{
    return std::make_shared<FORInternalDecoder>(args.fieldType);
}

}
