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

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

class RLEEncodedValue final : public EncodedValue
{
public:
    explicit RLEEncodedValue(const VarVal value, const VarVal runLength, const DataType valueType)
        : value(value), runLength(runLength), valueType(valueType)
    {
    }

    [[nodiscard]] size_t getTotalSizeInBytes() const override;
    void writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const override;

private:
    VarVal value;
    VarVal runLength;
    DataType valueType;
};

/// Run-Length Encoding. Decoded by RLEInternalDecoder. Represents a run of a value i as value and run length byte-aligned.
/// Run-Length is represented as UINT8, so the maximum length before split is 256. (Write length - 1, since a run length of 0 is impossible).
/// Needs to hold the last received value and run length as state for streaming encoding.
/// No meta-data required for decoding.
class RLEInternalEncoder final : public InternalEncoder
{
public:
    explicit RLEInternalEncoder(const DataType inputType) : inputType(inputType) { }

    [[nodiscard]] std::unique_ptr<EncodedValue> encodeValue(const VarVal value) override;
    [[nodiscard]] size_t getEncodedValueSizeInBytes() const override;
    [[nodiscard]] size_t getStateSizeInBytes() const override;
    [[nodiscard]] EncodingResult encodeColumn(std::span<const uint8_t> columnSpan, int8_t* resultAddress) const override;
    [[nodiscard]] size_t getMaxEncodedColumnSizeInBytes(size_t numberOfValues) const override;

    static InternalEncoderRegistryReturnType provideEncoder(InternalEncoderRegistryArguments args);

private:
    /// DataType of the VarVals that this Encoder receives
    DataType inputType;
};
}
