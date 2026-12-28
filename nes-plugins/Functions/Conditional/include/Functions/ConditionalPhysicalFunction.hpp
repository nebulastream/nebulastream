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

#include <cstddef>
#include <string>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{

/// A single WHEN condition together with its THEN result.
struct WhenThenPhysicalFunction
{
    PhysicalFunction when;
    PhysicalFunction then;
};

/// Executes a CASE WHEN expression at runtime. Evaluates the conditions in order and returns the
/// result of the first condition that holds, or the default result if none hold.
class ConditionalPhysicalFunction final
{
public:
    ConditionalPhysicalFunction(std::vector<WhenThenPhysicalFunction> whenThens, PhysicalFunction elseCase, DataType resultType);
    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;
    [[nodiscard]] std::string describe() const;

    static PhysicalFunctionRegistryReturnType createConditional(PhysicalFunctionRegistryArguments arguments);

private:
    /// Assigns the result of the first of the branches from @param branch on whose condition holds, or the default result.
    void executeFrom(size_t branch, VarVal& result, const Record& record, ArenaRef& arena) const;

    std::vector<WhenThenPhysicalFunction> whenThens;
    PhysicalFunction elseCase;
    DataType resultType;
};

static_assert(PhysicalFunctionConcept<ConditionalPhysicalFunction>);

}
