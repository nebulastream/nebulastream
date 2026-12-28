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

#include <Internal/DeltaInternalDecoder.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include <DataTypes/DataType.hpp>
#include <Internal/DeltaCodecFormat.hpp>
#include <ErrorHandling.hpp>
#include <InternalDecoderRegistry.hpp>

namespace NES
{

namespace
{
/// Inverse of encodeBlocks in DeltaInternalEncoder.cpp.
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

        const uint8_t deltaWidth = encoded[position++];
        INVARIANT(deltaWidth <= sizeof(U), "Delta width {} exceeds value width {}", deltaWidth, sizeof(U));
        const size_t bitmapSize = nullable ? DeltaCodec::nullBitmapSize(valuesInBlock) : 0;
        const size_t blockBytes = bitmapSize + sizeof(U) + ((valuesInBlock - 1) * deltaWidth);
        INVARIANT(position + blockBytes <= encoded.size(), "Delta block starting at value {} exceeds the encoded column", blockStart);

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

        U current;
        std::memcpy(&current, encoded.data() + position, sizeof(U));
        position += sizeof(U);
        storeValue(blockStart, current);
        for (size_t i = blockStart + 1; i < blockEnd; ++i)
        {
            U zigZagDelta = 0;
            std::memcpy(&zigZagDelta, encoded.data() + position, deltaWidth);
            position += deltaWidth;
            current = static_cast<U>(current + DeltaCodec::zigZagDecode(zigZagDelta));
            storeValue(i, current);
        }
    }
    INVARIANT(position == encoded.size(), "Delta column has {} trailing bytes", encoded.size() - position);
    return std::min(blockStart, numberOfValues);
}
}

DeltaInternalDecoder::DeltaInternalDecoder(const DataType outputType)
    : outputType(outputType), valueWidth(DeltaCodec::getValueWidth(outputType))
{
}

void DeltaInternalDecoder::decodeColumn(
    const std::span<const uint8_t> encodedColumn, const uint64_t metadata, const size_t numberOfValues, uint8_t* const destination) const
{
    const auto blockSize = static_cast<size_t>(metadata);
    INVARIANT(blockSize > 0, "Delta column has an invalid block size of 0");
    const size_t decodedValues = DeltaCodec::dispatchValueWidth(
        valueWidth,
        [&]<typename U>(U) { return decodeBlocks<U>(encodedColumn, numberOfValues, blockSize, outputType.nullable, destination); });
    INVARIANT(decodedValues == numberOfValues, "Delta column decoded to {} values, expected {}", decodedValues, numberOfValues);
}

InternalDecoderRegistryReturnType DeltaInternalDecoder::provideDecoder(InternalDecoderRegistryArguments args)
{
    return std::make_shared<DeltaInternalDecoder>(args.fieldType);
}

}
