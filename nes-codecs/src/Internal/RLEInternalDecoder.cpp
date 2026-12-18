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

#include <Internal/RLEInternalDecoder.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <memory>
#include <span>

#include <Internal/SlotSizeDispatch.hpp>
#include <ErrorHandling.hpp>
#include <InternalDecoderRegistry.hpp>

namespace NES
{

namespace
{
/// Inverse of encodeRuns in RLEInternalEncoder.cpp: per run [slot bytes][uint8_t runLength - 1].
template <size_t StaticSlotSize>
size_t decodeRuns(const std::span<const uint8_t> encoded, const size_t numberOfValues, const size_t runtimeSlotSize, uint8_t* const output)
{
    const size_t slotSize = StaticSlotSize != 0 ? StaticSlotSize : runtimeSlotSize;
    const size_t entrySize = slotSize + sizeof(uint8_t);
    size_t writtenValues = 0;
    for (size_t position = 0; position + entrySize <= encoded.size(); position += entrySize)
    {
        const uint8_t* const runValue = encoded.data() + position;
        const size_t runLength = static_cast<size_t>(runValue[slotSize]) + 1;
        INVARIANT(writtenValues + runLength <= numberOfValues, "RLE column decodes to more than {} values", numberOfValues);
        for (size_t i = 0; i < runLength; ++i)
        {
            std::memcpy(output + ((writtenValues + i) * slotSize), runValue, slotSize);
        }
        writtenValues += runLength;
    }
    return writtenValues;
}
}

void RLEInternalDecoder::decodeColumn(
    const std::span<const uint8_t> encodedColumn, uint64_t, const size_t numberOfValues, uint8_t* const destination) const
{
    const size_t slotSize = outputType.getSizeInBytesWithNull();
    INVARIANT(encodedColumn.size() % (slotSize + 1) == 0, "RLE column size ({}) is not a multiple of a run entry", encodedColumn.size());
    const size_t decodedValues = dispatchSlotSize(
        slotSize, [&](auto staticSlotSize) { return decodeRuns<staticSlotSize()>(encodedColumn, numberOfValues, slotSize, destination); });
    INVARIANT(decodedValues == numberOfValues, "RLE column decoded to {} values, expected {}", decodedValues, numberOfValues);
}

InternalDecoderRegistryReturnType RLEInternalDecoder::provideDecoder(InternalDecoderRegistryArguments args)
{
    return std::make_shared<RLEInternalDecoder>(args.fieldType);
}

}
