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

#include <Internal/RLEInternalCodec.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <span>
#include <utility>

#include <Interface/RecordLayoutUtil.hpp>
#include <InternalCodec.hpp>
#include <InternalCodecRegistry.hpp>
#include <ErrorHandling.hpp>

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

std::unique_ptr<EncodedValue> RLEInternalCodec::encodeValue(const VarVal)
{
    /// TBD, currently not applicable to the record-by-record approach, since we cannot predict the spot to write to in the buffer during trace time.
    std::unreachable();
}

size_t RLEInternalCodec::getStateSizeInBytes() const
{
    return inputType.getSizeInBytesWithNull() + sizeof(uint8_t);
}

size_t RLEInternalCodec::getEncodedValueSizeInBytes() const
{
    return inputType.getSizeInBytesWithNull() + sizeof(uint8_t);
}

EncodingResult RLEInternalCodec::encodeColumn(const std::span<const uint8_t> columnSpan, int8_t* resultAddress) const
{
    /// A slot is the in-buffer representation of a single value: [null byte, if nullable][value bytes].
    /// We compare and copy whole slots byte-wise. This is type-agnostic and lossless (e.g., distinguishes 0.0 and -0.0),
    /// and keeps the null byte, so nullable fields need no special handling.
    /// Output format, per run: [slot bytes][uint8_t runLength - 1].
    /// The caller must provide at least (columnSpan.size() / slotSize) * getEncodedValueSizeInBytes() bytes at resultAddress (worst case: no runs).
    const size_t slotSize = inputType.getSizeInBytesWithNull();

    constexpr size_t maxRunLength = static_cast<size_t>(std::numeric_limits<uint8_t>::max()) + 1;
    const size_t numberOfValues = columnSpan.size() / slotSize;
    const uint8_t* const input = columnSpan.data();
    auto* output = reinterpret_cast<uint8_t*>(resultAddress);
    size_t writtenBytes = 0;

    size_t runStart = 0;
    while (runStart < numberOfValues)
    {
        const uint8_t* const runValue = input + (runStart * slotSize);
        size_t runLength = 1;
        while (runStart + runLength < numberOfValues && runLength < maxRunLength
               && std::memcmp(runValue, input + ((runStart + runLength) * slotSize), slotSize) == 0)
        {
            ++runLength;
        }

        std::memcpy(output + writtenBytes, runValue, slotSize);
        writtenBytes += slotSize;
        output[writtenBytes] = static_cast<uint8_t>(runLength - 1);
        writtenBytes += sizeof(uint8_t);

        runStart += runLength;
    }

    return EncodingResult{.writtenBytes = writtenBytes};
}

InternalCodecRegistryReturnType RLEInternalCodec::provideCodec(InternalCodecRegistryArguments args)
{
    return std::make_shared<RLEInternalCodec>(args.fieldType);
}
}
