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

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

class DeltaEncodedValue final : public EncodedValue
{
public:
    explicit DeltaEncodedValue(const VarVal delta, const DataType valueType) : delta(delta), valueType(valueType) { }

    [[nodiscard]] size_t getTotalSizeInBytes() const override;
    void writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const override;

private:
    VarVal delta;
    DataType valueType;
};

/// Block-based Delta Encoding. Decoded by DeltaInternalDecoder. See DeltaCodecFormat.hpp for the exact format.
/// Splits the column into blocks and stores, per block, the first value and the zig-zag encoded deltas between consecutive values
/// with the smallest byte width that fits all deltas of the block. Effective for sorted or slowly changing values, e.g., timestamps or ids.
/// Supports all fixed-size types of 1, 2, 4 or 8 bytes. Needs to hold the previous value as state for streaming encoding.
/// The block size is passed to the decoder as metadata.
class DeltaInternalEncoder final : public InternalEncoder
{
public:
    explicit DeltaInternalEncoder(DataType inputType);

    [[nodiscard]] std::unique_ptr<EncodedValue> encodeValue(VarVal value) override;
    [[nodiscard]] size_t getEncodedValueSizeInBytes() const override;
    [[nodiscard]] size_t getStateSizeInBytes() const override;
    [[nodiscard]] EncodingResult encodeColumn(std::span<const uint8_t> columnSpan, int8_t* resultAddress) const override;
    [[nodiscard]] size_t getMaxEncodedColumnSizeInBytes(size_t numberOfValues) const override;

    static InternalEncoderRegistryReturnType provideEncoder(InternalEncoderRegistryArguments args);

private:
    /// DataType of the VarVals that this Encoder receives
    DataType inputType;
    /// Width of a value without its null byte
    size_t valueWidth;
    size_t blockSize;
};
}
