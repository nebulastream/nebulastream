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

#include <DataTypes/DataType.hpp>
#include <InternalDecoder.hpp>
#include <InternalDecoderRegistry.hpp>

namespace NES
{

/// Decodes columns written by RLEInternalEncoder::encodeColumn by writing each run's value runLength times.
class RLEInternalDecoder final : public InternalDecoder
{
public:
    explicit RLEInternalDecoder(const DataType outputType) : outputType(outputType) { }

    void
    decodeColumn(std::span<const uint8_t> encodedColumn, uint64_t metadata, size_t numberOfValues, uint8_t* destination) const override;

    static InternalDecoderRegistryReturnType provideDecoder(InternalDecoderRegistryArguments args);

private:
    DataType outputType;
};

}
