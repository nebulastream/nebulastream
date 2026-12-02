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

#include <string>
#include <string_view>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Image/ImageFunction.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Logger/Formatter.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/ReflectionFwd.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{

/// The IMAGE_* functions (see Image/ImageOps.hpp for what each one does). An image is a VARSIZED value with a header,
/// all other arguments are integers, and the result is an image, a packed blob (UINT64) or a number (INT64). The
/// result is null if any argument is null.
class ImageLogicalFunction final
{
public:
    ImageLogicalFunction(ImageFunctionKind kind, std::vector<LogicalFunction> children);

    [[nodiscard]] bool operator==(const ImageLogicalFunction& rhs) const;

    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] LogicalFunction withInferredDataType(const Schema<Field, Unordered>& schema) const;

    [[nodiscard]] std::vector<LogicalFunction> getChildren() const;
    [[nodiscard]] ImageLogicalFunction withChildren(const std::vector<LogicalFunction>& children) const;

    [[nodiscard]] ImageFunctionKind getKind() const;
    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] std::string explain(ExplainVerbosity verbosity) const;

    /// NOLINTBEGIN(readability-identifier-naming)
    static LogicalFunctionRegistryReturnType createIMAGE_FROM_RAW(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_CROP(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_BGR2HSV(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_IN_RANGE(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_MORPH_OPEN(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_LARGEST_BLOB(LogicalFunctionRegistryArguments arguments);
    static LogicalFunctionRegistryReturnType createIMAGE_READ_7SEG(LogicalFunctionRegistryArguments arguments);
    /// NOLINTEND(readability-identifier-naming)

private:
    ImageFunctionKind kind;
    DataType dataType;
    std::vector<LogicalFunction> children;
};

namespace detail
{
struct ReflectedImageLogicalFunction
{
    ImageFunctionKind kind;
    std::vector<LogicalFunction> children;
};
}

template <>
struct Unreflector<ImageLogicalFunction>
{
    ImageLogicalFunction operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

template <>
struct Reflector<ImageLogicalFunction>
{
    Reflected operator()(const ImageLogicalFunction& function, const ReflectionContext& context) const;
};

static_assert(LogicalFunctionConcept<ImageLogicalFunction>);

}

FMT_OSTREAM(NES::ImageLogicalFunction);
