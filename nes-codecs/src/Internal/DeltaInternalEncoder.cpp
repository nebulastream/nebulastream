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

#include <Internal/DeltaInternalEncoder.hpp>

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
#include <ErrorHandling.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

size_t DeltaEncodedValue::getTotalSizeInBytes() const
{
    return valueType.getSizeInBytesWithNull();
}

void DeltaEncodedValue::writeEncodedValue(const nautilus::val<int8_t*>&, const VarSizedStoreFn&) const
{
    /// TBD
    std::unreachable();
}

DeltaInternalEncoder::DeltaInternalEncoder(const DataType inputType)
    : inputType(inputType), valueWidth(DeltaCodec::getValueWidth(inputType)), blockSize(DeltaCodec::DEFAULT_BLOCK_SIZE)
{
}

std::unique_ptr<EncodedValue> DeltaInternalEncoder::encodeValue(const VarVal)
{
    /// TBD, currently not applicable to the record-by-record approach, since we cannot predict the spot to write to in the buffer during trace time.
    std::unreachable();
}

size_t DeltaInternalEncoder::getStateSizeInBytes() const
{
    /// Previous value
    return valueWidth;
}

size_t DeltaInternalEncoder::getEncodedValueSizeInBytes() const
{
    /// Worst case: delta requires the full value width
    return inputType.getSizeInBytesWithNull();
}

namespace
{
template <typename U>
void storeBytes(uint8_t* const destination, const U value, const size_t width)
{
    /// Little-endian truncation to width bytes, so that the decoder can read back any width into a zero-initialized U.
    static_assert(std::endian::native == std::endian::little, "Delta codec assumes a little-endian host");
    std::memcpy(destination, &value, width);
}

template <typename U>
size_t
encodeBlocks(const uint8_t* const input, const size_t numberOfValues, const size_t blockSize, const bool nullable, uint8_t* const output)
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

        /// First pass: determine the delta width of the block.
        U maxDelta = 0;
        U previous = loadValue(blockStart);
        for (size_t i = blockStart + 1; i < blockEnd; ++i)
        {
            const U current = loadValue(i);
            maxDelta = std::max(maxDelta, DeltaCodec::zigZagEncode(static_cast<U>(current - previous)));
            previous = current;
        }
        const uint8_t deltaWidth = DeltaCodec::requiredDeltaWidth(maxDelta);
        output[writtenBytes++] = deltaWidth;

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

        /// Second pass: write the first value and the deltas.
        previous = loadValue(blockStart);
        storeBytes(output + writtenBytes, previous, sizeof(U));
        writtenBytes += sizeof(U);
        if (deltaWidth == 0)
        {
            continue;
        }
        for (size_t i = blockStart + 1; i < blockEnd; ++i)
        {
            const U current = loadValue(i);
            storeBytes(output + writtenBytes, DeltaCodec::zigZagEncode(static_cast<U>(current - previous)), deltaWidth);
            writtenBytes += deltaWidth;
            previous = current;
        }
    }
    return writtenBytes;
}
}

EncodingResult DeltaInternalEncoder::encodeColumn(const std::span<const uint8_t> columnSpan, int8_t* resultAddress) const
{
    const size_t slotSize = inputType.getSizeInBytesWithNull();
    INVARIANT(columnSpan.size() % slotSize == 0, "Column size ({}) is not a multiple of the slot size ({})", columnSpan.size(), slotSize);
    const size_t numberOfValues = columnSpan.size() / slotSize;
    auto* const output = reinterpret_cast<uint8_t*>(resultAddress);
    const size_t writtenBytes = DeltaCodec::dispatchValueWidth(
        valueWidth,
        [&]<typename U>(U) { return encodeBlocks<U>(columnSpan.data(), numberOfValues, blockSize, inputType.nullable, output); });
    return EncodingResult{.writtenBytes = writtenBytes, .metadata = blockSize};
}

size_t DeltaInternalEncoder::getMaxEncodedColumnSizeInBytes(const size_t numberOfValues) const
{
    /// Worst case: every delta requires the full value width. Per block, a header byte and, if nullable, the null bitmap.
    const size_t blocks = DeltaCodec::numberOfBlocks(numberOfValues, blockSize);
    const size_t perBlockOverhead = sizeof(uint8_t) + (inputType.nullable ? DeltaCodec::nullBitmapSize(blockSize) : 0);
    return (numberOfValues * valueWidth) + (blocks * perBlockOverhead);
}

InternalEncoderRegistryReturnType DeltaInternalEncoder::provideEncoder(InternalEncoderRegistryArguments args)
{
    return std::make_shared<DeltaInternalEncoder>(args.fieldType);
}
}
