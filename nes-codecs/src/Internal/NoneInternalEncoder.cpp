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

#include <Internal/NoneInternalEncoder.hpp>

#include <cstddef>
#include <cstring>
#include <memory>
#include <span>

#include <Interface/RecordLayoutUtil.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

size_t NoneEncodedValue::getTotalSizeInBytes() const
{
    return valueType.getSizeInBytesWithNull();
}

void NoneEncodedValue::writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const
{
    /// Directly write the wrapped, un-encoded value to the buffer address.
    writeVarVal(valueType, address, value, storeVarSized);
}

std::unique_ptr<EncodedValue> NoneInternalEncoder::encodeValue(const VarVal value)
{
    /// Simply wrap value into NoneEncodedValue
    return std::make_unique<NoneEncodedValue>(value, inputType);
}

size_t NoneInternalEncoder::getStateSizeInBytes() const
{
    return 0;
}

size_t NoneInternalEncoder::getEncodedValueSizeInBytes() const
{
    return inputType.getSizeInBytesWithNull();
}

EncodingResult NoneInternalEncoder::encodeColumn(const std::span<const uint8_t> columnSpan, int8_t* resultAddress) const
{
    /// Copy bytes from column span into resultAddress.
    std::memcpy(resultAddress, columnSpan.data(), columnSpan.size());
    return EncodingResult{.writtenBytes = columnSpan.size()};
}

size_t NoneInternalEncoder::getMaxEncodedColumnSizeInBytes(const size_t numberOfValues) const
{
    return numberOfValues * inputType.getSizeInBytesWithNull();
}

InternalEncoderRegistryReturnType NoneInternalEncoder::provideEncoder(InternalEncoderRegistryArguments args)
{
    return std::make_shared<NoneInternalEncoder>(args.fieldType);
}
}
