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

#include <Functions/ImagePhysicalFunction.hpp>

#include <cstdint>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Image/ImageFunction.hpp>
#include <Image/ImageOps.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES
{
namespace
{
/// The native side of the calls. Every call takes at most six arguments, so that it passes in registers with every
/// compilation backend: two coordinates share one argument (32 bits each), and so do the three bounds of IMAGE_IN_RANGE
/// (16 bits each), and so do the digit count and threshold of IMAGE_READ_7SEG (32 bits each).
constexpr uint64_t LOW32 = 0xFFFFFFFF;
constexpr uint64_t LOW16 = 0xFFFF;
constexpr uint64_t HALF_SHIFT = 32;
constexpr uint64_t THIRD_SHIFT = 16;

int64_t low32(uint64_t packed)
{
    return static_cast<int32_t>(static_cast<uint32_t>(packed & LOW32));
}

int64_t high32(uint64_t packed)
{
    return static_cast<int32_t>(static_cast<uint32_t>(packed >> HALF_SHIFT));
}

int64_t field16(uint64_t packed, uint32_t index)
{
    return static_cast<int16_t>(static_cast<uint16_t>((packed >> (THIRD_SHIFT * index)) & LOW16));
}

Image::Rect unpackRect(uint64_t topLeft, uint64_t bottomRight)
{
    return Image::Rect{.x0 = low32(topLeft), .y0 = high32(topLeft), .x1 = low32(bottomRight), .y1 = high32(bottomRight)};
}

uint64_t fromRawSizeProxy(uint64_t rawSize, int64_t width, int64_t height, int64_t format)
{
    return Image::fromRawSize(rawSize, width, height, format);
}

uint64_t fromRawProxy(int8_t* raw, uint64_t rawSize, int64_t width, int64_t height, int64_t format, int8_t* out)
{
    return Image::fromRaw(raw, rawSize, width, height, format, out);
}

uint64_t cropSizeProxy(int8_t* img, uint64_t size, uint64_t topLeft, uint64_t bottomRight)
{
    return Image::cropSize(img, size, unpackRect(topLeft, bottomRight));
}

uint64_t cropProxy(int8_t* img, uint64_t size, uint64_t topLeft, uint64_t bottomRight, int8_t* out)
{
    return Image::crop(img, size, unpackRect(topLeft, bottomRight), out);
}

uint64_t sameSizeProxy(int8_t* img, uint64_t size)
{
    return Image::sameSize(img, size);
}

uint64_t bgrToHsvProxy(int8_t* img, uint64_t size, int8_t* out)
{
    return Image::bgrToHsv(img, size, out);
}

uint64_t inRangeSizeProxy(int8_t* img, uint64_t size)
{
    return Image::inRangeSize(img, size);
}

uint64_t inRangeProxy(int8_t* img, uint64_t size, uint64_t low, uint64_t high, int8_t* out)
{
    const Image::Bounds bounds{
        .low = {field16(low, 0), field16(low, 1), field16(low, 2)}, .high = {field16(high, 0), field16(high, 1), field16(high, 2)}};
    return Image::inRange(img, size, bounds, out);
}

uint64_t morphOpenProxy(int8_t* img, uint64_t size, int64_t kernel, int8_t* out)
{
    return Image::morphOpen(img, size, kernel, out);
}

uint64_t largestBlobProxy(int8_t* img, uint64_t size, int64_t minArea, int64_t maxArea)
{
    return Image::largestBlob(img, size, minArea, maxArea);
}

int64_t readSevenSegmentProxy(int8_t* img, uint64_t size, uint64_t topLeft, uint64_t bottomRight, uint64_t digitsAndThreshold)
{
    return Image::readSevenSegment(
        img, size, unpackRect(topLeft, bottomRight), low32(digitsAndThreshold), static_cast<double>(high32(digitsAndThreshold)));
}

nautilus::val<int64_t> asInt64(const VarVal& value)
{
    return value.castToType(DataType::Type::INT64).getRawValueAs<nautilus::val<int64_t>>();
}

nautilus::val<uint64_t> asUInt64(const VarVal& value)
{
    return value.castToType(DataType::Type::UINT64).getRawValueAs<nautilus::val<uint64_t>>();
}

nautilus::val<uint64_t> pack32(const VarVal& low, const VarVal& high)
{
    return (asUInt64(low) & nautilus::val<uint64_t>(LOW32)) | (asUInt64(high) << nautilus::val<uint64_t>(HALF_SHIFT));
}

nautilus::val<uint64_t> pack16(const VarVal& first, const VarVal& second, const VarVal& third)
{
    const nautilus::val<uint64_t> mask(LOW16);
    return (asUInt64(first) & mask) | ((asUInt64(second) & mask) << nautilus::val<uint64_t>(THIRD_SHIFT))
        | ((asUInt64(third) & mask) << nautilus::val<uint64_t>(2 * THIRD_SHIFT));
}
}

ImagePhysicalFunction::ImagePhysicalFunction(ImageFunctionKind kind, std::vector<PhysicalFunction> children, DataType outputType)
    : kind(kind), children(std::move(children)), outputType(std::move(outputType))
{
}

VarVal ImagePhysicalFunction::compute(const std::vector<VarVal>& arguments, ArenaRef& arena) const
{
    const auto image = arguments.at(0).getRawValueAs<VariableSizedData>();
    const auto content = image.getContent();
    const auto size = image.getSize();
    switch (kind)
    {
        case ImageFunctionKind::FromRaw: {
            const auto width = asInt64(arguments.at(1));
            const auto height = asInt64(arguments.at(2));
            const auto format = asInt64(arguments.at(3));
            const auto output = arena.allocateVariableSizedData(nautilus::invoke(fromRawSizeProxy, size, width, height, format));
            const auto written = nautilus::invoke(fromRawProxy, content, size, width, height, format, output.getContent());
            return VariableSizedData(output.getContent(), written);
        }
        case ImageFunctionKind::Crop: {
            const auto topLeft = pack32(arguments.at(1), arguments.at(2));
            const auto bottomRight = pack32(arguments.at(3), arguments.at(4));
            const auto output = arena.allocateVariableSizedData(nautilus::invoke(cropSizeProxy, content, size, topLeft, bottomRight));
            const auto written = nautilus::invoke(cropProxy, content, size, topLeft, bottomRight, output.getContent());
            return VariableSizedData(output.getContent(), written);
        }
        case ImageFunctionKind::BgrToHsv: {
            const auto output = arena.allocateVariableSizedData(nautilus::invoke(sameSizeProxy, content, size));
            const auto written = nautilus::invoke(bgrToHsvProxy, content, size, output.getContent());
            return VariableSizedData(output.getContent(), written);
        }
        case ImageFunctionKind::InRange: {
            const auto low = pack16(arguments.at(1), arguments.at(2), arguments.at(3));
            const auto high = pack16(arguments.at(4), arguments.at(5), arguments.at(6));
            const auto output = arena.allocateVariableSizedData(nautilus::invoke(inRangeSizeProxy, content, size));
            const auto written = nautilus::invoke(inRangeProxy, content, size, low, high, output.getContent());
            return VariableSizedData(output.getContent(), written);
        }
        case ImageFunctionKind::MorphOpen: {
            const auto output = arena.allocateVariableSizedData(nautilus::invoke(sameSizeProxy, content, size));
            const auto written = nautilus::invoke(morphOpenProxy, content, size, asInt64(arguments.at(1)), output.getContent());
            return VariableSizedData(output.getContent(), written);
        }
        case ImageFunctionKind::LargestBlob:
            return nautilus::invoke(largestBlobProxy, content, size, asInt64(arguments.at(1)), asInt64(arguments.at(2)));
        case ImageFunctionKind::ReadSevenSegment: {
            const auto topLeft = pack32(arguments.at(1), arguments.at(2));
            const auto bottomRight = pack32(arguments.at(3), arguments.at(4));
            const auto digitsAndThreshold = pack32(arguments.at(5), arguments.at(6));
            return nautilus::invoke(readSevenSegmentProxy, content, size, topLeft, bottomRight, digitsAndThreshold);
        }
    }
    std::unreachable();
}

VarVal ImagePhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    std::vector<VarVal> arguments;
    arguments.reserve(children.size());
    for (const auto& child : children)
    {
        arguments.push_back(child.execute(record, arena));
    }
    if (not outputType.nullable)
    {
        return compute(arguments, arena);
    }

    /// A null argument may carry no image at all, so the operation does not run on it.
    nautilus::val<bool> anyNull(false);
    for (const auto& argument : arguments)
    {
        anyNull = anyNull or argument.isNull();
    }
    if (anyNull)
    {
        if (outputType.isType(DataType::Type::VARSIZED))
        {
            return VarVal{arena.allocateVariableSizedData(nautilus::val<uint64_t>(0)), true, anyNull};
        }
        return VarVal{nautilus::val<uint64_t>(0), true, anyNull}.castToType(outputType.type);
    }
    const auto result = compute(arguments, arena);
    return result.customVisit([&]<typename T>(const T& raw) { return VarVal{raw, true, nautilus::val<bool>(false)}; });
}

namespace
{
PhysicalFunctionRegistryReturnType create(ImageFunctionKind kind, PhysicalFunctionRegistryArguments arguments)
{
    /// The logical function validated the argument count, so a mismatch here is a lowering bug.
    PRECONDITION(
        arguments.childFunctions.size() == imageFunctionInfo(kind).arity,
        "{} requires {} child functions, but got {}",
        imageFunctionInfo(kind).name,
        imageFunctionInfo(kind).arity,
        arguments.childFunctions.size());
    return ImagePhysicalFunction{kind, std::move(arguments.childFunctions), std::move(arguments.outputType)};
}
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_FROM_RAW(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::FromRaw, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_CROP(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::Crop, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_BGR2HSV(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::BgrToHsv, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_IN_RANGE(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::InRange, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_MORPH_OPEN(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::MorphOpen, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_LARGEST_BLOB(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::LargestBlob, std::move(arguments));
}

PhysicalFunctionRegistryReturnType ImagePhysicalFunction::createIMAGE_READ_7SEG(PhysicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::ReadSevenSegment, std::move(arguments));
}

}
