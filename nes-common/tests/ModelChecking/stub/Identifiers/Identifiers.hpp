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

/// Minimal stand-in for the GenMC harness (see stub/ErrorHandling.hpp).
#pragma once
#include <cstdint>
namespace NES
{
struct SequenceNumber
{
    using Underlying = uint64_t;
    static constexpr Underlying INVALID = 0;
    static constexpr Underlying INITIAL = 1;
    explicit SequenceNumber(Underlying value) : value(value) { }
    Underlying value;
};
struct ChunkNumber
{
    using Underlying = uint64_t;
    static constexpr Underlying INVALID = 0;
    static constexpr Underlying INITIAL = 1;
    explicit ChunkNumber(Underlying value) : value(value) { }
    Underlying value;
};
}
