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

#include <DataTypes/VarVal.hpp>
#include <Interface/VarSizedAccessFn.hpp>

namespace NES
{
/// A VarVal or composition of VarVals holding a single encoded value.
class EncodedValue
{
public:
    EncodedValue() = default;
    virtual ~EncodedValue() = default;

    /// Returns the total amount of bytes that the encoded value will take up within a TupleBuffer.
    [[nodiscard]] virtual size_t getTotalSizeInBytes() const = 0;

    /// Writes the composite elements of the encoded value into the buffer at the provided address.
    virtual void writeEncodedValue(const nautilus::val<int8_t*>& address, const VarSizedStoreFn& storeVarSized) const = 0;
};

/// Holds the state of an InternalEncoder object.
/// There are two reasons why we choose to implement this as separate class:
/// 1. Clean separation between an Encoder and its state. Encoders might also share the same state, for example, different implementations of the same underlying Encoder.
/// 2. Sometimes, part of the state or the whole state is needed for random-access of decoding of encoded values. In this case, the state needs to provide a function to serialize itself and write itself into a buffer (tbd).
class InternalEncoderState
{
public:
    InternalEncoderState() = default;
    virtual ~InternalEncoderState() = default;

    /// Returns the total amount of bytes that the serialized state will take up within a TupleBuffer.
    [[nodiscard]] virtual size_t getTotalSizeInBytes() const = 0;
};

/// Result of the encoding of a whole block
struct EncodingResult
{
    size_t writtenBytes;
    /// 64 bits for encoder-specific metadata, handed to the matching InternalDecoder.
    uint64_t metadata = 0;
};

class InternalEncoder
{
public:
    InternalEncoder() = default;
    virtual ~InternalEncoder() = default;

    /// Encodes the value within the VarVal on-the-fly, based on the Encoder and the EncoderState.
    /// Returns an EncodedValue object, encapsulating all the VarVals the encoded value is composed of.
    virtual std::unique_ptr<EncodedValue> encodeValue(VarVal value) = 0;

    /// Encode the whole column contained in colum span at once. To be used for block-based encoding in the network sink.
    /// Returns metadata describing the encoding as well as the amount of bytes written to resultAddress.
    virtual EncodingResult encodeColumn(std::span<const uint8_t> columnSpan, int8_t* resultAddress) const = 0;

    /// Upper bound of the bytes that encodeColumn writes for a column of numberOfValues values. Used to allocate memory before encoding.
    [[nodiscard]] virtual size_t getMaxEncodedColumnSizeInBytes(size_t numberOfValues) const = 0;

    [[nodiscard]] virtual size_t getEncodedValueSizeInBytes() const = 0;
    [[nodiscard]] virtual size_t getStateSizeInBytes() const = 0;
};
}
