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
#include <type_traits>

#include <DataTypes/DataType.hpp>
#include <ErrorHandling.hpp>

/// Shared definition of the block-based frame-of-reference (FOR) encoding format, used by FORInternalEncoder and FORInternalDecoder.
///
/// The column is split into blocks of up to blockSize values (default is 128, a multiple of 128 is recommended). Each block is laid out as:
/// [uint8_t offsetWidth][null bitmap (only for nullable columns)][reference: W bytes][n offsets: offsetWidth bytes each]
/// W is the size of a value of the column's data type.
///
/// The reference is the minimum value of the block, so every offset (value - reference) is non-negative (avoids zig-zag encding).
/// Offsets are computed with wrapping arithmetic on the raw W-byte values, so the decoder does not need to know the order, and the encoding is lossless for all fixed-size types.
/// FOR is effective for values that lie in a narrow range but are not ordered. For ordered values, DELTA is usually the better fit.
///
/// offsetWidth results from byte-packing all the offsets of one block. offsetWidth <= W, and offsetWidth in {0, 1, 2, 4, 8}.
/// A width of 0 encodes a constant block, which stores no offsets and is decoded to n * reference.
///
/// The null bitmap holds one bit per value (LSB first), set if the value's null byte is non-zero.
/// The values of null slots are encoded as any other value, keeping the encoding byte-exact.
///
/// The block layout helpers (null bitmap, block count, width computation, width dispatch) are shared with DeltaCodecFormat.hpp.
namespace NES::FORCodec
{

/// Number of values per block. Small blocks adapt the offset width to local value ranges, large blocks amortize the block header.
constexpr size_t DEFAULT_BLOCK_SIZE = 128;

/// Value width of a field, without the null byte. Only fixed-size values of 1, 2, 4 or 8 bytes are supported.
inline size_t getValueWidth(const DataType& type)
{
    const size_t valueWidth = type.getSizeInBytesWithoutNull();
    if (valueWidth != 1 && valueWidth != 2 && valueWidth != 4 && valueWidth != 8)
    {
        throw UnknownInternalCodec("FOR codec does not support fields of type {} ({} bytes per value)", type, valueWidth);
    }
    return valueWidth;
}

/// Maps a raw value to an unsigned key, whose unsigned order matches the order of the value's data type.
/// Flipping the sign bit maps signed integers order-preservingly onto unsigned integers.
/// Since the mapping adds a constant (modulo 2^W), wrapping differences of keys equal wrapping differences of the raw values.
template <typename U>
requires std::is_unsigned_v<U>
constexpr U orderKey(const U rawValue, const bool isSigned)
{
    constexpr U signBit = static_cast<U>(U{1} << ((sizeof(U) * 8) - 1));
    return isSigned ? static_cast<U>(rawValue ^ signBit) : rawValue;
}

}
