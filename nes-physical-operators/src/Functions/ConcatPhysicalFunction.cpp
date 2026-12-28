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

#include <Functions/ConcatPhysicalFunction.hpp>

#include <cstdint>
#include <string>
#include <utility>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <nautilus/control_flow.hpp>
#include <nautilus/std/cstring.h>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <select.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES
{

ConcatPhysicalFunction::ConcatPhysicalFunction(PhysicalFunction leftPhysicalFunction, PhysicalFunction rightPhysicalFunction)
    : leftPhysicalFunction(std::move(leftPhysicalFunction)), rightPhysicalFunction(std::move(rightPhysicalFunction))
{
}

VarVal ConcatPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    const auto leftValue = leftPhysicalFunction.execute(record, arena);
    const auto rightValue = rightPhysicalFunction.execute(record, arena);
    const auto leftVariableSizedData = leftValue.getRawValueAs<VariableSizedData>();
    const auto rightVariableSizedData = rightValue.getRawValueAs<VariableSizedData>();

    const bool nullable = leftValue.isNullable() or rightValue.isNullable();
    const auto newNull = nullable and (leftValue.isNull() or rightValue.isNull());
    const auto newSize
        = nautilus::select(newNull, nautilus::val<uint64_t>{0}, leftVariableSizedData.getSize() + rightVariableSizedData.getSize());
    const auto newVarSizeData = arena.allocateVariableSizedData(newSize);

    /// Writing the left value and then the right value to the new variable sized data
    const auto copyValues = [&]
    {
        nautilus::memcpy(newVarSizeData.getContent(), leftVariableSizedData.getContent(), leftVariableSizedData.getSize());
        nautilus::memcpy(
            newVarSizeData.getContent() + leftVariableSizedData.getSize(),
            rightVariableSizedData.getContent(),
            rightVariableSizedData.getSize());
    };

    if (not nullable)
    {
        copyValues();
    }
    else
    {
        nautilus::If(not newNull, [&] { copyValues(); });
    }
    return VarVal{newVarSizeData, nullable, newNull};
}

PhysicalFunctionRegistryReturnType ConcatPhysicalFunction::createConcat(PhysicalFunctionRegistryArguments physicalFunctionRegistryArguments)
{
    PRECONDITION(physicalFunctionRegistryArguments.childFunctions.size() == 2, "Concat function must have exactly two child functions");
    return ConcatPhysicalFunction(physicalFunctionRegistryArguments.childFunctions[0], physicalFunctionRegistryArguments.childFunctions[1]);
}

std::string ConcatPhysicalFunction::describe() const
{
    return fmt::format("CONCAT({}, {})", leftPhysicalFunction.describe(), rightPhysicalFunction.describe());
}

}
