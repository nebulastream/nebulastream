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
#include <cstdint>
#include <ostream>
#include <sstream>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongTypeFormat.hpp> ///NOLINT: required for fmt
#include <Util/Logger/Formatter.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Position of a buffer, covering [`sequenceNumber` - `sequenceRangeOffset`, `sequenceNumber`] with respect to the `chunkNumber`
/// , in the sequence of its origin.
/// Sequence number ranges should never overlap.
struct SequenceData
{
    SequenceData(SequenceNumber sequenceNumber, uint32_t sequenceRangeOffset, ChunkNumber chunkNumber, bool lastChunk);
    explicit SequenceData();

    friend std::ostream& operator<<(std::ostream& os, const SequenceData& obj);

    /// Checks sequenceNumber, then chunkNumber, then lastChunk, then sequenceRangeOffset
    friend auto operator<=>(const SequenceData& lhs, const SequenceData& rhs) = default;

    SequenceNumber::Underlying sequenceNumber;
    ChunkNumber::Underlying chunkNumber;
    bool lastChunk;
    uint32_t sequenceRangeOffset;
};

inline void checkSequenceRange(const SequenceNumber IF_PRECONDITION(last), const uint32_t IF_PRECONDITION(offset))
{
    PRECONDITION(
        offset == 0 || last.getRawValue() >= SequenceNumber::INITIAL + offset,
        "Sequence range [{} - {}, {}] starts below the first sequence number",
        last,
        offset,
        last);
}

[[nodiscard]] inline SequenceNumber::Underlying firstSequenceOfRange(const SequenceNumber last, const uint32_t offset)
{
    checkSequenceRange(last, offset);
    return last.getRawValue() - offset;
}

}

FMT_OSTREAM(NES::SequenceData);
