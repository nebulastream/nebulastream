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

#include <Functions/AssertNotNullPhysicalFunction.hpp>

#include <utility>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

AssertNotNullPhysicalFunction::AssertNotNullPhysicalFunction(PhysicalFunction childPhysicalFunction)
    : childPhysicalFunction(std::move(childPhysicalFunction))
{
}

VarVal AssertNotNullPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    const auto inputValue = childPhysicalFunction.execute(record, arena);
    /// isNullable() is known when the function is traced: a value that is not nullable needs no check.
    if (inputValue.isNullable())
    {
        if (inputValue.isNull())
        {
            nautilus::invoke(+[] { throw NullValueAsserted("ASSERT_NOT_NULL got a NULL value"); });
        }
    }
    return inputValue.customVisit([](const auto& value) { return VarVal(value, false, nautilus::val<bool>(false)); });
}

/// NOLINTNEXTLINE(readability-identifier-naming, readability-convert-member-functions-to-static)
PhysicalFunctionRegistryReturnType
AssertNotNullPhysicalFunction::createASSERT_NOT_NULL(PhysicalFunctionRegistryArguments physicalFunctionRegistryArguments)
{
    PRECONDITION(
        physicalFunctionRegistryArguments.childFunctions.size() == 1, "ASSERT_NOT_NULL function must have exactly one child function");
    return AssertNotNullPhysicalFunction(physicalFunctionRegistryArguments.childFunctions[0]);
}
}
