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

#include <Functions/BitsPhysicalFunction.hpp>

#include <cstdint>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES
{
namespace
{
constexpr int64_t BITS_IN_VALUE = 64;

uint64_t bits(uint64_t value, int64_t offset, int64_t width)
{
    if (offset < 0 or offset >= BITS_IN_VALUE or width <= 0)
    {
        return 0;
    }
    const auto shifted = value >> static_cast<uint64_t>(offset);
    if (width >= BITS_IN_VALUE)
    {
        return shifted;
    }
    return shifted & ((uint64_t{1} << static_cast<uint64_t>(width)) - 1);
}
}

BitsPhysicalFunction::BitsPhysicalFunction(std::vector<PhysicalFunction> children, DataType outputType)
    : children(std::move(children)), outputType(std::move(outputType))
{
}

VarVal BitsPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    std::vector<VarVal> arguments;
    arguments.reserve(children.size());
    for (const auto& child : children)
    {
        arguments.push_back(child.execute(record, arena));
    }
    VarVal result = nautilus::invoke(
        bits,
        arguments.at(0).castToType(DataType::Type::UINT64).getRawValueAs<nautilus::val<uint64_t>>(),
        arguments.at(1).castToType(DataType::Type::INT64).getRawValueAs<nautilus::val<int64_t>>(),
        arguments.at(2).castToType(DataType::Type::INT64).getRawValueAs<nautilus::val<int64_t>>());
    if (not outputType.nullable)
    {
        return result;
    }
    /// The native function is total, so it may run on the placeholder value of a null argument; the result is null then.
    nautilus::val<bool> anyNull(false);
    for (const auto& argument : arguments)
    {
        anyNull = anyNull or argument.isNull();
    }
    return result.customVisit([&]<typename T>(const T& raw) { return VarVal{raw, true, anyNull}; });
}

PhysicalFunctionRegistryReturnType BitsPhysicalFunction::createBITS(PhysicalFunctionRegistryArguments arguments)
{
    /// The logical function validated the argument count, so a mismatch here is a lowering bug.
    PRECONDITION(arguments.childFunctions.size() == 3, "BITS requires 3 child functions, but got {}", arguments.childFunctions.size());
    return BitsPhysicalFunction{std::move(arguments.childFunctions), std::move(arguments.outputType)};
}

}
