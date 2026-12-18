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
#include <span>

namespace NES
{

/// Encoder counterpart.
/// Decoders are stateless, so a single instance can be shared between threads.
class InternalDecoder
{
public:
    InternalDecoder() = default;
    virtual ~InternalDecoder() = default;

    /// Decodes numberOfValues values from encodedColumn into destination.
    /// Destination must point to space with enough allocated memory.
    /// Metadata holds codec specific information, which was produced during encoding of the column and has to be used for decoding.
    virtual void decodeColumn(std::span<const uint8_t> encodedColumn, uint64_t metadata, size_t numberOfValues, uint8_t* destination) const
        = 0;
};

}
