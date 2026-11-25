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

#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

/// Physical implementation of ASSERT_NOT_NULL: returns the value of the child as not nullable and throws NullValueAsserted
/// for a NULL value, which stops the query.
class AssertNotNullPhysicalFunction final
{
public:
    explicit AssertNotNullPhysicalFunction(PhysicalFunction childPhysicalFunction);
    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;

    /// NOLINTNEXTLINE(readability-identifier-naming)
    static PhysicalFunctionRegistryReturnType createASSERT_NOT_NULL(PhysicalFunctionRegistryArguments arguments);

private:
    PhysicalFunction childPhysicalFunction;
};

static_assert(PhysicalFunctionConcept<AssertNotNullPhysicalFunction>);

}
