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

#include <Functions/ImageLogicalFunction.hpp>

#include <cstddef>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Image/ImageFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{
namespace
{
/// The argument count comes from the user's query or a serialized plan, so a bad count is reported rather than asserted.
ImageLogicalFunction create(ImageFunctionKind kind, std::vector<LogicalFunction> children)
{
    const auto& info = imageFunctionInfo(kind);
    if (children.size() != info.arity)
    {
        throw CannotDeserialize("{} expects {} arguments, but got {}", info.name, info.arity, children.size());
    }
    return ImageLogicalFunction{kind, std::move(children)};
}
}

ImageLogicalFunction::ImageLogicalFunction(ImageFunctionKind kind, std::vector<LogicalFunction> children)
    : kind(kind), dataType(DataTypeProvider::provideDataType(DataType::Type::UNDEFINED)), children(std::move(children))
{
    INVARIANT(
        this->children.size() == imageFunctionInfo(kind).arity,
        "{} requires {} children, but got {}",
        imageFunctionInfo(kind).name,
        imageFunctionInfo(kind).arity,
        this->children.size());
}

bool ImageLogicalFunction::operator==(const ImageLogicalFunction& rhs) const
{
    return kind == rhs.kind and children == rhs.children;
}

DataType ImageLogicalFunction::getDataType() const
{
    return dataType;
}

LogicalFunction ImageLogicalFunction::withInferredDataType(const Schema<Field, Unordered>& schema) const
{
    const auto& info = imageFunctionInfo(kind);
    auto copy = *this;
    copy.children = children | std::views::transform([&](const LogicalFunction& child) { return child.withInferredDataType(schema); })
        | std::ranges::to<std::vector>();

    auto nullable = DataType::NULLABLE::NOT_NULLABLE;
    for (size_t index = 0; index < copy.children.size(); ++index)
    {
        const auto childType = copy.children.at(index).getDataType();
        if (index == 0 and not childType.isType(DataType::Type::VARSIZED))
        {
            throw DifferentFieldTypeExpected("{} expects an image (VARSIZED) as its first argument, but got {}", info.name, childType);
        }
        if (index > 0 and not childType.isInteger())
        {
            throw DifferentFieldTypeExpected(
                "{} expects integer arguments after the image, but argument {} is {}", info.name, index + 1, childType);
        }
        if (childType.nullable)
        {
            nullable = DataType::NULLABLE::IS_NULLABLE;
        }
    }
    copy.dataType = DataTypeProvider::provideDataType(info.result, nullable);
    return copy;
}

std::vector<LogicalFunction> ImageLogicalFunction::getChildren() const
{
    return children;
}

ImageLogicalFunction ImageLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    PRECONDITION(children.size() == imageFunctionInfo(kind).arity, "{} requires {} children", getType(), imageFunctionInfo(kind).arity);
    auto copy = *this;
    copy.children = children;
    return copy;
}

ImageFunctionKind ImageLogicalFunction::getKind() const
{
    return kind;
}

std::string_view ImageLogicalFunction::getType() const
{
    return imageFunctionInfo(kind).name;
}

std::string ImageLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    const auto explained = children | std::views::transform([verbosity](const LogicalFunction& child) { return child.explain(verbosity); })
        | std::ranges::to<std::vector>();
    return fmt::format("{}({})", getType(), fmt::join(explained, ", "));
}

Reflected Reflector<ImageLogicalFunction>::operator()(const ImageLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedImageLogicalFunction{.kind = function.getKind(), .children = function.getChildren()});
}

ImageLogicalFunction Unreflector<ImageLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [kind, children] = context.unreflect<detail::ReflectedImageLogicalFunction>(reflected);
    return create(kind, std::move(children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_FROM_RAW(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::FromRaw, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_CROP(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::Crop, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_BGR2HSV(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::BgrToHsv, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_IN_RANGE(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::InRange, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_MORPH_OPEN(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::MorphOpen, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_LARGEST_BLOB(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::LargestBlob, std::move(arguments.children));
}

LogicalFunctionRegistryReturnType ImageLogicalFunction::createIMAGE_READ_7SEG(LogicalFunctionRegistryArguments arguments)
{
    return create(ImageFunctionKind::ReadSevenSegment, std::move(arguments.children));
}

}
