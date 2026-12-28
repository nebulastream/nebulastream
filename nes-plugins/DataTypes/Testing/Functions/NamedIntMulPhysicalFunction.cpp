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
#include <NamedIntMulPhysicalFunction.hpp>

#include <cstdint>
#include <limits>
#include <utility>

#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <select.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES
{

NamedIntMulPhysicalFunction::NamedIntMulPhysicalFunction(PhysicalFunction leftPhysicalFunction, PhysicalFunction rightPhysicalFunction)
    : leftPhysicalFunction(std::move(leftPhysicalFunction)), rightPhysicalFunction(std::move(rightPhysicalFunction))
{
}

VarVal NamedIntMulPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    const auto leftValue = leftPhysicalFunction.execute(record, arena);
    const auto rightValue = rightPhysicalFunction.execute(record, arena);

    /// The product of two INT32 values always fits into an INT64, so multiplying in INT64 cannot overflow.
    const auto lhs = leftValue.getRawValueAs<nautilus::val<int64_t>>();
    const auto rhs = rightValue.getRawValueAs<nautilus::val<int64_t>>();
    const nautilus::val<int64_t> product = lhs * rhs;

    const nautilus::val<int64_t> int32Min{std::numeric_limits<int32_t>::min()};
    const nautilus::val<int64_t> int32Max{std::numeric_limits<int32_t>::max()};
    const nautilus::val<int64_t> clampedAbove = nautilus::select(product > int32Max, int32Max, product);
    const auto clamped = nautilus::select(clampedAbove < int32Min, int32Min, clampedAbove);
    const auto result = static_cast<nautilus::val<int32_t>>(clamped);

    const auto newNull = leftValue.isNull() or rightValue.isNull();
    return VarVal{result, leftValue.isNullable() or rightValue.isNullable(), newNull};
}

std::string NamedIntMulPhysicalFunction::describe() const
{
    return fmt::format("{} * {}", leftPhysicalFunction.describe(), rightPhysicalFunction.describe());
}

PhysicalFunctionRegistryReturnType
NamedIntMulPhysicalFunction::createMul_NamedInt_NamedInt(const PhysicalFunctionRegistryArguments& arguments)
{
    PRECONDITION(arguments.childFunctions.size() == 2, "Mul expects exactly two children functions");
    return NamedIntMulPhysicalFunction(arguments.childFunctions.at(0), arguments.childFunctions.at(1));
}
}
