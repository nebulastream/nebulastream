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

#include <Functions/ConditionalPhysicalFunction.hpp>

#include <iterator>
#include <string>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <nautilus/control_flow.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <Util.hpp>
#include <static.hpp>

namespace NES
{
namespace
{
/// Groups the leading elements of the flat child list into (when, then) pairs, leaving out the
/// trailing default result.
std::vector<WhenThenPhysicalFunction> groupWhenThens(const std::vector<PhysicalFunction>& children)
{
    std::vector<WhenThenPhysicalFunction> whenThens;
    whenThens.reserve(children.size() / 2);
    for (auto when = children.begin(); when != std::prev(children.end()); when += 2)
    {
        whenThens.push_back(WhenThenPhysicalFunction{.when = *when, .then = *std::next(when)});
    }
    return whenThens;
}

/// Branches may disagree on whether they can produce a null, while the expression as a whole has
/// one declared type. Rebuilding the result pins it to that type instead of to the branch that
/// produced it.
VarVal withDeclaredType(const VarVal& value, const DataType& resultType)
{
    return value.customVisit([&]<typename T>(const T& raw) { return VarVal{raw, resultType.nullable, value.isNull()}; });
}
}

ConditionalPhysicalFunction::ConditionalPhysicalFunction(
    std::vector<WhenThenPhysicalFunction> whenThens, PhysicalFunction elseCase, DataType resultType)
    : whenThens(std::move(whenThens)), elseCase(std::move(elseCase)), resultType(std::move(resultType))
{
}

VarVal ConditionalPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    /// The branches assign to one result variable, as a value created in an arm of a nautilus::If must not outlive the arm.
    /// docs/technical/nautilus_branches.md explains why.
    ///
    /// Every path assigns the result, so this null is never returned.
    auto result = createNautilusNullValue(resultType.type);
    executeFrom(0, result, record, arena);
    return result;
}

void ConditionalPhysicalFunction::executeFrom(const size_t branch, VarVal& result, const Record& record, ArenaRef& arena) const
{
    if (branch == whenThens.size())
    {
        result = withDeclaredType(elseCase.execute(record, arena), resultType);
        return;
    }
    const auto& [when, then] = whenThens.at(branch);
    /// A null condition is not true, so it does not select its branch.
    nautilus::If(
        when.execute(record, arena).isTrue(),
        [&] { result = withDeclaredType(then.execute(record, arena), resultType); },
        [&] { executeFrom(branch + 1, result, record, arena); });
}

PhysicalFunctionRegistryReturnType ConditionalPhysicalFunction::createConditional(PhysicalFunctionRegistryArguments arguments)
{
    /// The logical function already validated the argument shape and types, so a bad shape here is a lowering bug.
    PRECONDITION(
        arguments.childFunctions.size() >= 3 and arguments.childFunctions.size() % 2 == 1,
        "ConditionalPhysicalFunction requires an odd number of child functions >= 3 (when/then pairs plus a default), but got {}",
        arguments.childFunctions.size());
    return ConditionalPhysicalFunction{groupWhenThens(arguments.childFunctions), arguments.childFunctions.back(), arguments.outputType};
}

std::string ConditionalPhysicalFunction::describe() const
{
    std::string text = "CASE";
    for (const auto& [when, then] : whenThens)
    {
        text += fmt::format(" WHEN {} THEN {}", when.describe(), then.describe());
    }
    return fmt::format("{} ELSE {} END", text, elseCase.describe());
}

}
