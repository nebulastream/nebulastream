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
#include <DataTypes/VarVal.hpp>

#include <variant>

#include <nautilus/function.hpp>
#include <nautilus/select.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// The divisor of / and % with a nullable operand: a zero that is not null fails, a zero that is null becomes 1 (the result is
/// null anyway). It depends on the divisor's type only, so it is not part of the visit of both operands.
VarVal VarVal::nonZeroDivisor(void (*onZero)()) const
{
    return std::visit(
        [this, onZero]<typename T>(const T& divisor)
        {
            if constexpr (requires(T typed) { nautilus::select(typed == T{0}, T{1}, typed); })
            {
                if (divisor == T{0} and not isNull())
                {
                    nautilus::invoke(onZero);
                }
                return VarVal{nautilus::select(divisor == T{0}, T{1}, divisor), nullable, null};
            }
            else
            {
                return *this;
            }
        },
        value);
}

VarVal VarVal::operator/(const VarVal& other) const
{
    return divideBy(
        isNullable() or other.isNullable() ? other.nonZeroDivisor(+[] { throw ArithmeticalError("Can not divide by zero!"); }) : other);
}

VarVal VarVal::operator%(const VarVal& other) const
{
    return moduloBy(
        isNullable() or other.isNullable() ? other.nonZeroDivisor(+[] { throw ArithmeticalError("Can not modulo by zero!"); }) : other);
}

DEFINE_OPERATOR_VAR_VAL_BINARY(divideBy, /);
DEFINE_OPERATOR_VAR_VAL_BINARY(moduloBy, %);

}
