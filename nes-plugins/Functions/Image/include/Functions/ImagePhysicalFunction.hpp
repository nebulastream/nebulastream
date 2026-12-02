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

#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Image/ImageFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

/// Executes the IMAGE_* functions by calling the native operations in Image/ImageOps.hpp. An image-producing function
/// asks for its output size first, allocates that much in the arena, and then lets the operation write the output.
class ImagePhysicalFunction final
{
public:
    ImagePhysicalFunction(ImageFunctionKind kind, std::vector<PhysicalFunction> children, DataType outputType);

    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;

    /// NOLINTBEGIN(readability-identifier-naming)
    static PhysicalFunctionRegistryReturnType createIMAGE_FROM_RAW(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_CROP(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_BGR2HSV(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_IN_RANGE(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_MORPH_OPEN(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_LARGEST_BLOB(PhysicalFunctionRegistryArguments arguments);
    static PhysicalFunctionRegistryReturnType createIMAGE_READ_7SEG(PhysicalFunctionRegistryArguments arguments);
    /// NOLINTEND(readability-identifier-naming)

private:
    [[nodiscard]] VarVal compute(const std::vector<VarVal>& arguments, ArenaRef& arena) const;

    ImageFunctionKind kind;
    std::vector<PhysicalFunction> children;
    DataType outputType;
};

static_assert(PhysicalFunctionConcept<ImagePhysicalFunction>);

}
