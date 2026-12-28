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

class FOREncodedValue final : public EncodedValue
{
public:
    explicit FOREncodedValue(const VarVal offset, const DataType valueType) : offset(offset), valueType(valueType) { }

    [[nodiscard]] size_t getTotalSizeInBytes() const override;
    void writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const override;

private:
    VarVal offset;
    DataType valueType;
};

/// Block-based Frame-of-Reference Encoding. Decoded by FORInternalDecoder. See FORCodecFormat.hpp for the exact format.
/// Splits the column into blocks and stores, per block, the minimum value as reference and the offsets of all values to this reference.
/// Offsets of a block are byte-packed, leading to the compressing effect of the codec.
/// Supports all fixed-size types of 1, 2, 4 or 8 bytes. Needs to hold the reference of the current block as state for streaming encoding.
/// The block size is passed to the decoder as metadata.
class FORInternalEncoder final : public InternalEncoder
{
public:
    explicit FORInternalEncoder(DataType inputType);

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
