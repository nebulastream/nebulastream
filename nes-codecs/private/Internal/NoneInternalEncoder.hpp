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
#include <string>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <InternalEncoder.hpp>
#include <InternalEncoderRegistry.hpp>

namespace NES
{

class NoneEncodedValue final : public EncodedValue
{
public:
    explicit NoneEncodedValue(const VarVal value, const DataType valueType) : value(value), valueType(valueType) { }

    [[nodiscard]] size_t getTotalSizeInBytes() const override;
    void writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const override;

private:
    VarVal value;
    DataType valueType;
};

/// Does not encode the received values. Returns the received VarVals wrapped into an NoneEncodedValue object. Does not hold any state.
class NoneInternalEncoder final : public InternalEncoder
{
public:
    explicit NoneInternalEncoder(const DataType inputType) : inputType(inputType) { }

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
