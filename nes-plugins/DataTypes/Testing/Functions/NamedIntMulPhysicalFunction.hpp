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

/// Multiplication function exclusively for two NamedInt values.
/// Under the hood, it uses MulLogicalFunction for type inference and validation.
/// Only the physical implementation differs from MulPhysicalFunction.
/// This function will return the minimal / maximal INT32 instead of overflowing the INT32 bounds.
/// (This does not have any practical use-case, but it is useful to exercise these kinds of physical function plugins in the systests.)
class NamedIntMulPhysicalFunction final
{
public:
    explicit NamedIntMulPhysicalFunction(PhysicalFunction leftPhysicalFunction, PhysicalFunction rightPhysicalFunction);
    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;
    static PhysicalFunctionRegistryReturnType createMul_NamedInt_NamedInt(const PhysicalFunctionRegistryArguments& arguments);
    [[nodiscard]] std::string describe() const;

private:
    PhysicalFunction leftPhysicalFunction;
    PhysicalFunction rightPhysicalFunction;
};

static_assert(PhysicalFunctionConcept<NamedIntMulPhysicalFunction>);
}
