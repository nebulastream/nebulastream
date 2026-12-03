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

#include <cstdint>
#include <iterator>
#include <span>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <nautilus/val_arith.hpp>
#include <nautilus/val_bool.hpp>
#include <nautilus/val_ptr.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <Util.hpp>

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

/// The variable that every branch assigns its result to, of the declared type; its initial value is never read.
VarVal resultVariable(const DataType& resultType)
{
    switch (resultType.type)
    {
        case DataType::Type::BOOLEAN:
            return VarVal{nautilus::val<bool>{false}};
        case DataType::Type::CHAR:
            return VarVal{nautilus::val<char>{0}};
        case DataType::Type::VARSIZED:
            return VarVal{VariableSizedData{nautilus::val<int8_t*>{nullptr}, nautilus::val<uint64_t>{0}}};
        default:
            return createNautilusConstValue(0, resultType.type);
    }
}

/// Assigns the result of the first branch whose condition holds to `result`, or the default result if none holds, as a chain of
/// if/else. Each branch assigns to the same variable instead of returning a value of its own: the tracer merges the paths after a
/// branch only where they hold the same live values, so with a value per branch, everything that the query does after the
/// expression would be traced once per branch, and every further CASE WHEN in the pipeline would double the trace again.
void assignFirstMatch(
    const std::span<const WhenThenPhysicalFunction> whenThens,
    const PhysicalFunction& elseCase,
    const DataType& resultType,
    VarVal& result,
    const Record& record,
    ArenaRef& arena)
{
    if (whenThens.empty())
    {
        result = withDeclaredType(elseCase.execute(record, arena), resultType);
        return;
    }
    const auto& [when, then] = whenThens.front();
    /// A condition that is null is not true, so it does not select its branch. Converting the
    /// condition to a bool already accounts for that.
    if (when.execute(record, arena))
    {
        result = withDeclaredType(then.execute(record, arena), resultType);
    }
    else
    {
        assignFirstMatch(whenThens.subspan(1), elseCase, resultType, result, record, arena);
    }
}
}

ConditionalPhysicalFunction::ConditionalPhysicalFunction(
    std::vector<WhenThenPhysicalFunction> whenThens, PhysicalFunction elseCase, DataType resultType)
    : whenThens(std::move(whenThens)), elseCase(std::move(elseCase)), resultType(std::move(resultType))
{
}

VarVal ConditionalPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    auto result = resultVariable(resultType);
    assignFirstMatch(whenThens, elseCase, resultType, result, record, arena);
    return result;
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
}
