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

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>

/// Scans of short texts, 8 bytes at a time. UDFs call the scans mostly on fields of a few bytes, where simdutf's dispatch and its
/// loop over the last bytes cost more than the scan.
namespace NESCodonPlugin
{
/// Up to this size, the functions below are faster than simdutf.
constexpr size_t ShortTextSize = 64;

/// The last size (1 to 7) bytes before end, of a text of textSize bytes, as a word filled with zero bytes.
inline uint64_t lastWord(const char* end, const size_t size, const size_t textSize)
{
    uint64_t word = 0;
    if (textSize >= sizeof(word))
    {
        std::memcpy(&word, end - sizeof(word), sizeof(word));
        return word >> (8 * (sizeof(word) - size));
    }
    if (size >= sizeof(uint32_t))
    {
        /// Two reads that overlap
        uint32_t first = 0;
        uint32_t last = 0;
        std::memcpy(&first, end - size, sizeof(first));
        std::memcpy(&last, end - sizeof(last), sizeof(last));
        return first | (uint64_t{last} << (8 * (size - sizeof(last))));
    }
    const auto byte = [end, size](const size_t index) { return uint64_t{static_cast<unsigned char>(*(end - size + index))} << (8 * index); };
    return byte(0) | byte(size / 2) | byte(size - 1);
}

/// Calls visit with each 8 bytes of the text; the last word is filled with zero bytes.
template <std::invocable<uint64_t> Visit>
void forEachWord(const char* data, const size_t size, Visit visit)
{
    size_t offset = 0;
    for (; offset + sizeof(uint64_t) <= size; offset += sizeof(uint64_t))
    {
        uint64_t word = 0;
        std::memcpy(&word, data + offset, sizeof(word));
        visit(word);
    }
    if (offset < size)
    {
        visit(lastWord(data + size, size - offset, size));
    }
}

inline bool isShortAscii(const char* data, const size_t size)
{
    uint64_t all = 0;
    forEachWord(data, size, [&all](const uint64_t word) { all |= word; });
    return (all & 0x8080808080808080U) == 0;
}

/// The bytes that are not continuation bytes (0b10xxxxxx). The text has at most ShortTextSize bytes, so the number of continuation
/// bytes fits into one byte (the sum of the 8 bytes of the counts).
inline size_t countShortCodePoints(const char* data, const size_t size)
{
    uint64_t counts = 0;
    forEachWord(data, size, [&counts](const uint64_t word) { counts += (word >> 7U) & ~(word >> 6U) & 0x0101010101010101U; });
    return size - ((counts * 0x0101010101010101U) >> 56U);
}
}
