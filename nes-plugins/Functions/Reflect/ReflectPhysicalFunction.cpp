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

#include <Functions/ReflectPhysicalFunction.hpp>

#include <cmath>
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
double reflect(double value, double low, double high)
{
    const auto range = high - low;
    if (not(range > 0))
    {
        return low;
    }
    auto folded = std::fmod(value - low, 2 * range);
    if (folded < 0)
    {
        folded += 2 * range;
    }
    return low + (folded <= range ? folded : (2 * range) - folded);
}
}

ReflectPhysicalFunction::ReflectPhysicalFunction(std::vector<PhysicalFunction> children, DataType outputType)
    : children(std::move(children)), outputType(std::move(outputType))
{
}

VarVal ReflectPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    std::vector<VarVal> arguments;
    arguments.reserve(children.size());
    for (const auto& child : children)
    {
        arguments.push_back(child.execute(record, arena));
    }
    VarVal result = nautilus::invoke(
        reflect,
        arguments.at(0).castToType(DataType::Type::FLOAT64).getRawValueAs<nautilus::val<double>>(),
        arguments.at(1).castToType(DataType::Type::FLOAT64).getRawValueAs<nautilus::val<double>>(),
        arguments.at(2).castToType(DataType::Type::FLOAT64).getRawValueAs<nautilus::val<double>>());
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

PhysicalFunctionRegistryReturnType ReflectPhysicalFunction::createREFLECT(PhysicalFunctionRegistryArguments arguments)
{
    /// The logical function validated the argument count, so a mismatch here is a lowering bug.
    PRECONDITION(arguments.childFunctions.size() == 3, "REFLECT requires 3 child functions, but got {}", arguments.childFunctions.size());
    return ReflectPhysicalFunction{std::move(arguments.childFunctions), std::move(arguments.outputType)};
}

}
