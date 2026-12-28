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

#include <Internal/FORInternalEncoder.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>
#include <utility>

#include <DataTypes/DataType.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <Internal/DeltaCodecFormat.hpp>
#include <Internal/FORCodecFormat.hpp>
#include <ErrorHandling.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

size_t FOREncodedValue::getTotalSizeInBytes() const
{
    return valueType.getSizeInBytesWithNull();
}

void FOREncodedValue::writeEncodedValue(const nautilus::val<int8_t*>&, const VarSizedStoreFn&) const
{
    /// TBD
    std::unreachable();
}

FORInternalEncoder::FORInternalEncoder(const DataType inputType)
    : inputType(inputType), valueWidth(FORCodec::getValueWidth(inputType)), blockSize(FORCodec::DEFAULT_BLOCK_SIZE)
{
}

std::unique_ptr<EncodedValue> FORInternalEncoder::encodeValue(const VarVal)
{
    /// TBD, currently not applicable to the record-by-record approach, since the reference depends on all values of a block.
    std::unreachable();
}

size_t FORInternalEncoder::getStateSizeInBytes() const
{
    /// Reference of the current block
    return valueWidth;
}

size_t FORInternalEncoder::getEncodedValueSizeInBytes() const
{
    /// Worst case: offset requires the full value width
    return inputType.getSizeInBytesWithNull();
}

namespace
{
template <typename U>
void storeBytes(uint8_t* const destination, const U value, const size_t width)
{
    /// Little-endian truncation to width bytes, so that the decoder can read back any width into a zero-initialized U.
    static_assert(std::endian::native == std::endian::little, "FOR codec assumes a little-endian host");
    std::memcpy(destination, &value, width);
}

template <typename U>
size_t encodeBlocks(
    const uint8_t* const input,
    const size_t numberOfValues,
    const size_t blockSize,
    const bool nullable,
    const bool isSigned,
    uint8_t* const output)
{
    const size_t nullOffset = nullable ? 1 : 0;
    const size_t slotSize = sizeof(U) + nullOffset;
    const auto loadValue = [&](const size_t index)
    {
        U value;
        std::memcpy(&value, input + (index * slotSize) + nullOffset, sizeof(U));
        return value;
    };

    size_t writtenBytes = 0;
    for (size_t blockStart = 0; blockStart < numberOfValues; blockStart += blockSize)
    {
        const size_t blockEnd = std::min(numberOfValues, blockStart + blockSize);

        /// First pass: determine the minimum (reference) and maximum of the block in the order of the data type.
        U minKey = FORCodec::orderKey(loadValue(blockStart), isSigned);
        U maxKey = minKey;
        for (size_t i = blockStart + 1; i < blockEnd; ++i)
        {
            const U key = FORCodec::orderKey(loadValue(i), isSigned);
            minKey = std::min(minKey, key);
            maxKey = std::max(maxKey, key);
        }
        const uint8_t offsetWidth = DeltaCodec::requiredDeltaWidth(static_cast<U>(maxKey - minKey));
        /// orderKey is its own inverse, so this maps the minimum key back to its raw value.
        const U reference = FORCodec::orderKey(minKey, isSigned);
        output[writtenBytes++] = offsetWidth;

        if (nullable)
        {
            uint8_t* const bitmap = output + writtenBytes;
            const size_t bitmapSize = DeltaCodec::nullBitmapSize(blockEnd - blockStart);
            std::memset(bitmap, 0, bitmapSize);
            for (size_t i = blockStart; i < blockEnd; ++i)
            {
                if (input[i * slotSize] != 0)
                {
                    const size_t bit = i - blockStart;
                    bitmap[bit / 8] |= static_cast<uint8_t>(1U << (bit % 8));
                }
            }
            writtenBytes += bitmapSize;
        }

        /// Second pass: write the reference and the offsets of all values to it.
        storeBytes(output + writtenBytes, reference, sizeof(U));
        writtenBytes += sizeof(U);
        if (offsetWidth == 0)
        {
            continue;
        }
        for (size_t i = blockStart; i < blockEnd; ++i)
        {
            storeBytes(output + writtenBytes, static_cast<U>(loadValue(i) - reference), offsetWidth);
            writtenBytes += offsetWidth;
        }
    }
    return writtenBytes;
}
}

EncodingResult FORInternalEncoder::encodeColumn(const std::span<const uint8_t> columnSpan, int8_t* resultAddress) const
{
    const size_t slotSize = inputType.getSizeInBytesWithNull();
    INVARIANT(columnSpan.size() % slotSize == 0, "Column size ({}) is not a multiple of the slot size ({})", columnSpan.size(), slotSize);
    const size_t numberOfValues = columnSpan.size() / slotSize;
    auto* const output = reinterpret_cast<uint8_t*>(resultAddress);
    const bool isSigned = inputType.isSignedInteger();
    const size_t writtenBytes = DeltaCodec::dispatchValueWidth(
        valueWidth,
        [&]<typename U>(U) { return encodeBlocks<U>(columnSpan.data(), numberOfValues, blockSize, inputType.nullable, isSigned, output); });
    return EncodingResult{.writtenBytes = writtenBytes, .metadata = blockSize};
}

size_t FORInternalEncoder::getMaxEncodedColumnSizeInBytes(const size_t numberOfValues) const
{
    /// Worst case: every offset requires the full value width. Per block, a header byte, the reference and, if nullable, the null bitmap.
    const size_t blocks = DeltaCodec::numberOfBlocks(numberOfValues, blockSize);
    const size_t perBlockOverhead = sizeof(uint8_t) + valueWidth + (inputType.nullable ? DeltaCodec::nullBitmapSize(blockSize) : 0);
    return (numberOfValues * valueWidth) + (blocks * perBlockOverhead);
}

InternalEncoderRegistryReturnType FORInternalEncoder::provideEncoder(InternalEncoderRegistryArguments args)
{
    return std::make_shared<FORInternalEncoder>(args.fieldType);
}
}
