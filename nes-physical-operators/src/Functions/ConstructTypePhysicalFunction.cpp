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

#include <Functions/ConstructTypePhysicalFunction.hpp>

#include <cstddef>
#include <cstdint>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Interface/VarsizedResolver.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <nautilus/val.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <static.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>

namespace NES
{

ConstructTypePhysicalFunction::ConstructTypePhysicalFunction(std::vector<PhysicalFunction> childFunctions, DataType outputType)
    : childFunctions(std::move(childFunctions)), outputType(std::move(outputType))
{
}

VarVal ConstructTypePhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    PRECONDITION(outputType.type == DataType::Type::STRUCT, "ConstructTypePhysicalFunction expects STRUCT outputType, got {}", outputType);
    PRECONDITION(
        childFunctions.size() == outputType.fields.size(),
        "ConstructType child count ({}) must match subfield count of {} ({})",
        childFunctions.size(),
        outputType.typeName,
        outputType.fields.size());

    const nautilus::val<int8_t*> structBuffer = arena.allocateMemory(outputType.getSizeInBytesWithoutNull());
    StructData structData{structBuffer, outputType.fields, true, inlineVarSizedLoader(), inlineVarSizedStore()};

    /// Child i is written into field i of struct.
    for (nautilus::static_val<size_t> i = 0; i < childFunctions.size(); ++i)
    {
        structData.writeAt(i, childFunctions.at(i).execute(record, arena));
    }
    return VarVal{structData, outputType.nullable, nautilus::val<bool>{false}};
}

std::string ConstructTypePhysicalFunction::describe() const
{
    return fmt::format(
        "{}({})",
        outputType.typeName.value_or(fmt::format("{}", outputType)),
        fmt::join(childFunctions | std::views::transform([](const auto& child) { return child.describe(); }), ", "));
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PhysicalFunctionRegistryReturnType ConstructTypePhysicalFunction::createConstructType(PhysicalFunctionRegistryArguments arguments)
{
    return ConstructTypePhysicalFunction(std::move(arguments.childFunctions), std::move(arguments.outputType));
}

}
