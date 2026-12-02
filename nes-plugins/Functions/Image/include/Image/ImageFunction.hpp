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

#include <array>
#include <cstddef>
#include <cstdint>
#include <string_view>
#include <DataTypes/DataType.hpp>

namespace NES
{

/// The IMAGE_* functions. One logical and one physical function class serve all of them; the kind selects the
/// operation, its SQL name, its argument count and its result type.
enum class ImageFunctionKind : uint8_t
{
    FromRaw,
    Crop,
    BgrToHsv,
    InRange,
    MorphOpen,
    LargestBlob,
    ReadSevenSegment
};

struct ImageFunctionInfo
{
    ImageFunctionKind kind;
    std::string_view name;
    size_t arity;
    DataType::Type result;
};

inline constexpr std::array<ImageFunctionInfo, 7> IMAGE_FUNCTIONS{{
    {.kind = ImageFunctionKind::FromRaw, .name = "IMAGE_FROM_RAW", .arity = 4, .result = DataType::Type::VARSIZED},
    {.kind = ImageFunctionKind::Crop, .name = "IMAGE_CROP", .arity = 5, .result = DataType::Type::VARSIZED},
    {.kind = ImageFunctionKind::BgrToHsv, .name = "IMAGE_BGR2HSV", .arity = 1, .result = DataType::Type::VARSIZED},
    {.kind = ImageFunctionKind::InRange, .name = "IMAGE_IN_RANGE", .arity = 7, .result = DataType::Type::VARSIZED},
    {.kind = ImageFunctionKind::MorphOpen, .name = "IMAGE_MORPH_OPEN", .arity = 2, .result = DataType::Type::VARSIZED},
    {.kind = ImageFunctionKind::LargestBlob, .name = "IMAGE_LARGEST_BLOB", .arity = 3, .result = DataType::Type::UINT64},
    {.kind = ImageFunctionKind::ReadSevenSegment, .name = "IMAGE_READ_7SEG", .arity = 7, .result = DataType::Type::INT64},
}};

constexpr const ImageFunctionInfo& imageFunctionInfo(ImageFunctionKind kind)
{
    return IMAGE_FUNCTIONS.at(static_cast<size_t>(kind));
}

}
