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
#include <bit>
#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <utility>

#include <DataTypes/DataType.hpp>
#include <ErrorHandling.hpp>

/// Shared definition of the block-based delta encoding format, used by DeltaInternalEncoder and DeltaInternalDecoder.
///
/// The column is split into blocks of up to blockSize values (default is 128, a multiple of 128 is recommended). Each block is laid out as:
/// [uint8_t deltaWidth][null bitmap (only for nullable columns)][first value: W bytes][(n - 1) deltas: deltaWidth bytes each]
/// W is the size of a value of the column's data type.
///
/// A delta is the difference to the previous value, computed with wrapping arithmetic on the raw W-byte value interpreted as
/// unsigned integer and zig-zag encoded, so that small negative deltas also result in small numbers.
///
/// deltaWidth results from byte-packing all the deltas of one block. deltaWidth <= W, and deltaWidth in {0, 1, 2, 4, 8}.
/// A width of 0 encodes a constant block (in a run-length fashion, such a block is decoded to blockSize * firstValue).
/// Since values are handled as raw bits, the encoding is lossless for all fixed-sized types, including floats.
/// However, delta is not likely to perform particularly well for floats, since byte-packing will not be effective here.
///
/// The null bitmap holds one bit per value (LSB first), set if the value's null byte is non-zero.
/// The values of null slots are encoded as any other value, keeping the encoding byte-exact.
namespace NES::DeltaCodec
{

/// Number of values per block. Small blocks adapt the delta width to local value ranges, large blocks amortize the block header.
constexpr size_t DEFAULT_BLOCK_SIZE = 128;

inline size_t nullBitmapSize(const size_t numberOfValues)
{
    /// Despite using one bit per value, the bitmap needs to be byte-sized.
    return (numberOfValues + 7) / 8;
}

inline size_t numberOfBlocks(const size_t numberOfValues, const size_t blockSize)
{
    return (numberOfValues + blockSize - 1) / blockSize;
}

/// Value width of a field, without the null byte. Only fixed-size values of 1, 2, 4 or 8 bytes are supported.
inline size_t getValueWidth(const DataType& type)
{
    const size_t valueWidth = type.getSizeInBytesWithoutNull();
    if (valueWidth != 1 && valueWidth != 2 && valueWidth != 4 && valueWidth != 8)
    {
        throw UnknownInternalCodec("Delta codec does not support fields of type {} ({} bytes per value)", type, valueWidth);
    }
    return valueWidth;
}

template <typename U>
requires std::is_unsigned_v<U>
constexpr U zigZagEncode(const U delta)
{
    using S = std::make_signed_t<U>;
    return static_cast<U>(static_cast<U>(delta << 1U) ^ static_cast<U>(static_cast<S>(delta) >> ((sizeof(U) * 8) - 1)));
}

template <typename U>
requires std::is_unsigned_v<U>
constexpr U zigZagDecode(const U encoded)
{
    return static_cast<U>((encoded >> 1U) ^ static_cast<U>(-static_cast<U>(encoded & 1U)));
}

/// Smallest width out of {0, 1, 2, 4, 8} that can hold maxDelta.
constexpr uint8_t requiredDeltaWidth(const uint64_t maxDelta)
{
    if (maxDelta == 0)
    {
        return 0;
    }
    const auto bytes = static_cast<uint8_t>((std::bit_width(maxDelta) + 7) / 8);
    return static_cast<uint8_t>(std::bit_ceil(bytes));
}

/// Calls f with the unsigned integer type matching the value width.
template <typename F>
decltype(auto) dispatchValueWidth(const size_t valueWidth, F&& f)
{
    switch (valueWidth)
    {
        case 1:
            return f(uint8_t{});
        case 2:
            return f(uint16_t{});
        case 4:
            return f(uint32_t{});
        case 8:
            return f(uint64_t{});
        default:
            INVARIANT(false, "Unsupported value width {} for delta codec", valueWidth);
            std::unreachable();
    }
}

}
