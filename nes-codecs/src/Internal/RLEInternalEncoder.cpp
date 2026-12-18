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

#include <Internal/RLEInternalEncoder.hpp>
#include <Internal/SlotSizeDispatch.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include <Interface/RecordLayoutUtil.hpp>
#include <ErrorHandling.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

size_t RLEEncodedValue::getTotalSizeInBytes() const
{
    return valueType.getSizeInBytesWithNull() + sizeof(uint8_t);
}

void RLEEncodedValue::writeEncodedValue(const nautilus::val<int8_t*>&, const VarSizedStoreFn&) const
{
    /// TBD
    std::unreachable();
}

std::unique_ptr<EncodedValue> RLEInternalEncoder::encodeValue(const VarVal)
{
    /// TBD, currently not applicable to the record-by-record approach, since we cannot predict the spot to write to in the buffer during trace time.
    std::unreachable();
}

size_t RLEInternalEncoder::getStateSizeInBytes() const
{
    return inputType.getSizeInBytesWithNull() + sizeof(uint8_t);
}

size_t RLEInternalEncoder::getEncodedValueSizeInBytes() const
{
    return inputType.getSizeInBytesWithNull() + sizeof(uint8_t);
}

namespace
{
/// Output format, per run: [slot bytes][uint8_t runLength - 1]. A slot is the in-buffer representation of a single value:
/// [null byte, if nullable][value bytes]. Slots are compared and copied byte-wise, which is type-agnostic, lossless
/// (e.g., distinguishes 0.0 and -0.0), and covers the null byte, so nullable fields need no special handling.
constexpr size_t MAX_RUN_LENGTH = static_cast<size_t>(std::numeric_limits<uint8_t>::max()) + 1;

template <size_t StaticSlotSize>
size_t encodeRuns(const uint8_t* const input, const size_t numberOfValues, const size_t runtimeSlotSize, uint8_t* const output)
{
    const size_t slotSize = StaticSlotSize != 0 ? StaticSlotSize : runtimeSlotSize;
    size_t writtenBytes = 0;
    size_t runStart = 0;
    while (runStart < numberOfValues)
    {
        const uint8_t* const runValue = input + (runStart * slotSize);
        const size_t maxRunEnd = std::min(numberOfValues, runStart + MAX_RUN_LENGTH);
        size_t runEnd = runStart + 1;
        while (runEnd < maxRunEnd && std::memcmp(runValue, input + (runEnd * slotSize), slotSize) == 0)
        {
            ++runEnd;
        }

        std::memcpy(output + writtenBytes, runValue, slotSize);
        output[writtenBytes + slotSize] = static_cast<uint8_t>(runEnd - runStart - 1);
        writtenBytes += slotSize + sizeof(uint8_t);
        runStart = runEnd;
    }
    return writtenBytes;
}
}

EncodingResult RLEInternalEncoder::encodeColumn(const std::span<const uint8_t> columnSpan, int8_t* resultAddress) const
{
    const size_t slotSize = inputType.getSizeInBytesWithNull();
    const size_t numberOfValues = columnSpan.size() / slotSize;
    auto* const output = reinterpret_cast<uint8_t*>(resultAddress);
    const size_t writtenBytes = dispatchSlotSize(
        slotSize, [&](auto staticSlotSize) { return encodeRuns<staticSlotSize()>(columnSpan.data(), numberOfValues, slotSize, output); });
    /// RLE does not produce metadata.
    return EncodingResult{.writtenBytes = writtenBytes};
}

size_t RLEInternalEncoder::getMaxEncodedColumnSizeInBytes(const size_t numberOfValues) const
{
    /// Worst case: no two consecutive values are equal.
    return numberOfValues * getEncodedValueSizeInBytes();
}

InternalEncoderRegistryReturnType RLEInternalEncoder::provideEncoder(InternalEncoderRegistryArguments args)
{
    return std::make_shared<RLEInternalEncoder>(args.fieldType);
}
}
