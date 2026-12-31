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

#include <concepts>
#include <cstdint>
#include <limits>
#include <ostream>
#include <string>
#include <type_traits>
#include <utility>
#include <variant>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <magic_enum/magic_enum.hpp>
#include <nautilus/select.hpp>
#include <nautilus/std/ostream.h>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>
#include <ErrorHandling.hpp>
#include <nameof.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_concepts.hpp>

namespace NES
{

VarVal::VarVal(VarVal&& other) noexcept : value(std::move(other.value)), null(std::move(other.null)), nullable(other.nullable)
{
}

VarVal& VarVal::operator=(const VarVal& other)
{
    if (value.index() != other.value.index())
    {
        throw UnknownOperation("Not allowed to change the data type via the assignment operator, please use castToType()!");
    }
    value = other.value;
    null = other.null;
    nullable = other.nullable;
    return *this;
}

VarVal& VarVal::operator=(VarVal&& other) /// NOLINT, as we need to have the option of throwing
{
    if (value.index() != other.value.index())
    {
        throw UnknownOperation("Not allowed to change the data type via the assignment operator, please use castToType()!");
    }
    value = std::move(other.value);
    null = other.null;
    nullable = std::move(other.nullable);
    return *this;
}

void VarVal::writeToMemory(const nautilus::val<int8_t*>& memRef) const
{
    std::visit(
        [&]<typename ValType>(const ValType& val)
        {
            if constexpr (std::is_same_v<ValType, VariableSizedData>)
            {
                throw UnknownOperation(std::string("VarVal T::operation=(val) not implemented for VariableSizedData"));
            }
            else
            {
                *static_cast<nautilus::val<typename ValType::raw_type*>>(memRef) = val;
            }
        },
        value);
}

nautilus::val<bool> VarVal::isNull() const
{
    return null;
}

bool VarVal::isNullable() const
{
    return nullable;
}

VarVal::operator bool() const
{
    const nautilus::val<int> valueInt = std::visit(
        []<typename T>(T& val) -> nautilus::val<int>
        {
            if constexpr (requires(T t) { t == nautilus::val<bool>(true); })
            {
                /// We have to do it like this. The reason is that during the comparison of the two values, @val is NOT converted to a bool
                /// but rather the val<bool>(false) is converted to std::common_type<T, bool>. This is a problem for any val that is not set to 1.
                /// As we will then compare val == 1, which will always be false.
                return nautilus::val<int>{!(val == nautilus::val<bool>(false))};
            }
            else
            {
                throw UnknownOperation();
            }
        },
        value);
    const auto retValue
        = nautilus::select((not(isNullable() and isNull()) and valueInt) == 1, nautilus::val<bool>{true}, nautilus::val<bool>{false});
    return retValue;
}

VarVal VarVal::castToType(const DataType::Type type) const
{
    switch (type)
    {
        case DataType::Type::CHAR: {
            return {getRawValueAs<nautilus::val<char>>(), nullable, null};
        }
        case DataType::Type::BOOLEAN: {
            return {getRawValueAs<nautilus::val<bool>>(), nullable, null};
        }
        case DataType::Type::INT8: {
            return {getRawValueAs<nautilus::val<int8_t>>(), nullable, null};
        }
        case DataType::Type::INT16: {
            return {getRawValueAs<nautilus::val<int16_t>>(), nullable, null};
        }
        case DataType::Type::INT32: {
            return {getRawValueAs<nautilus::val<int32_t>>(), nullable, null};
        }
        case DataType::Type::INT64: {
            return {getRawValueAs<nautilus::val<int64_t>>(), nullable, null};
        }
        case DataType::Type::UINT8: {
            return {getRawValueAs<nautilus::val<uint8_t>>(), nullable, null};
        }
        case DataType::Type::UINT16: {
            return {getRawValueAs<nautilus::val<uint16_t>>(), nullable, null};
        }
        case DataType::Type::UINT32: {
            return {getRawValueAs<nautilus::val<uint32_t>>(), nullable, null};
        }
        case DataType::Type::UINT64: {
            return {getRawValueAs<nautilus::val<uint64_t>>(), nullable, null};
        }
        case DataType::Type::FLOAT32: {
            return {getRawValueAs<nautilus::val<float>>(), nullable, null};
        }
        case DataType::Type::FLOAT64: {
            return {getRawValueAs<nautilus::val<double>>(), nullable, null};
        }
        case DataType::Type::VARSIZED: {
            return {getRawValueAs<VariableSizedData>(), nullable, null};
        }
        case DataType::Type::UNDEFINED:
            throw UnknownDataType("Not supporting reading {} data type from memory.", magic_enum::enum_name(type));
    }
    std::unreachable();
}

VarVal VarVal::readNonNullableVarValFromMemory(const nautilus::val<int8_t*>& memRef, const DataType type)
{
    PRECONDITION(
        not type.nullable,
        "This function can only be called if the data type is not nullable. Please use the overloaded function readVarValFromMemory(const "
        "nautilus::val<int8_t*>&, DataType, const nautilus::val<bool>&) instead!");
    return VarVal::readVarValFromMemory(memRef, type, nautilus::val<bool>(false));
}

VarVal VarVal::readVarValFromMemory(const nautilus::val<int8_t*>& memRef, const DataType type, const nautilus::val<bool>& null)
{
    switch (type.type)
    {
        case DataType::Type::BOOLEAN: {
            return {readValueFromMemRef<bool>(memRef), type.nullable, null};
        }
        case DataType::Type::INT8: {
            return {readValueFromMemRef<int8_t>(memRef), type.nullable, null};
        }
        case DataType::Type::INT16: {
            return {readValueFromMemRef<int16_t>(memRef), type.nullable, null};
        }
        case DataType::Type::INT32: {
            return {readValueFromMemRef<int32_t>(memRef), type.nullable, null};
        }
        case DataType::Type::INT64: {
            return {readValueFromMemRef<int64_t>(memRef), type.nullable, null};
        }
        case DataType::Type::CHAR: {
            return {readValueFromMemRef<char>(memRef), type.nullable, null};
        }
        case DataType::Type::UINT8: {
            return {readValueFromMemRef<uint8_t>(memRef), type.nullable, null};
        }
        case DataType::Type::UINT16: {
            return {readValueFromMemRef<uint16_t>(memRef), type.nullable, null};
        }
        case DataType::Type::UINT32: {
            return {readValueFromMemRef<uint32_t>(memRef), type.nullable, null};
        }
        case DataType::Type::UINT64: {
            return {readValueFromMemRef<uint64_t>(memRef), type.nullable, null};
        }
        case DataType::Type::FLOAT32: {
            return {readValueFromMemRef<float>(memRef), type.nullable, null};
        }
        case DataType::Type::FLOAT64: {
            return {readValueFromMemRef<double>(memRef), type.nullable, null};
        }
        case DataType::Type::VARSIZED:
        case DataType::Type::UNDEFINED:
            throw UnknownDataType("Not supporting reading {} data type from memory.", magic_enum::enum_name(type.type));
    }
    std::unreachable();
}

VarVal VarVal::select(const nautilus::val<bool>& condition, const VarVal& trueValue, const VarVal& falseValue)
{
    return std::visit(
        [&]<typename LHS, typename RHS>(const LHS& trueUnderlying, const RHS& falseUnderlying) -> VarVal
        {
            if constexpr (std::same_as<LHS, RHS> && !std::same_as<LHS, VariableSizedData>)
            {
                return VarVal{
                    nautilus::select(condition, trueUnderlying, falseUnderlying),
                    trueValue.nullable or falseValue.nullable,
                    nautilus::select(condition, trueValue.null, falseValue.null)};
            }

            if constexpr (std::same_as<LHS, RHS> && std::same_as<LHS, VariableSizedData>)
            {
                return VarVal{
                    VariableSizedData{
                        nautilus::select(condition, trueUnderlying.getContent(), falseUnderlying.getContent()),
                        nautilus::select(condition, trueUnderlying.getSize(), falseUnderlying.getSize())},
                    trueValue.nullable or falseValue.nullable,
                    nautilus::select(condition, trueValue.null, falseValue.null)};
            }
            throw UnknownOperation("select with different types! True: {} vs. False: {}", NAMEOF_TYPE(LHS), NAMEOF_TYPE(RHS));
            std::unreachable();
        }

        ,
        trueValue.value,
        falseValue.value);
}

nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& os, const VarVal& varVal)
{
    if (varVal.null)
    {
        return os << "NULL";
    }

    return std::visit(
        [&os]<typename T>(T& value) -> nautilus::val<std::ostream>&
        {
            /// If the T is of type uint8_t or int8_t, we want to convert it to an integer to print it as an integer and not as a char
            using Tremoved = std::remove_cvref_t<T>;
            if constexpr (
                std::is_same_v<Tremoved, nautilus::val<uint8_t>> || std::is_same_v<Tremoved, nautilus::val<int8_t>>
                || std::is_same_v<Tremoved, nautilus::val<unsigned char>> || std::is_same_v<Tremoved, nautilus::val<char>>)
            {
                return os.operator<<(static_cast<nautilus::val<int>>(value));
            }
            else if constexpr (requires(T::basic_type type) { os << (nautilus::val<typename T::basic_type>(type)); })
            {
                return os.operator<<(nautilus::val<typename T::basic_type>(value));
            }
            else if constexpr (requires { operator<<(os, value); })
            {
                return operator<<(os, value);
            }
            else
            {
                throw UnknownOperation();
                std::unreachable();
            }
        },
        varVal.value);
}

namespace
{
template <typename T>
struct IntegerOf
{
    using Type = void;
};

template <typename T>
requires(std::is_integral_v<T> and not std::is_same_v<T, bool> and not std::is_same_v<T, char>)
struct IntegerOf<nautilus::val<T>>
{
    using Type = T;
};

template <typename LHS, typename RHS>
constexpr bool isSignedWithUnsigned = []
{
    using Left = IntegerOf<LHS>::Type;
    using Right = IntegerOf<RHS>::Type;
    if constexpr (std::is_void_v<Left> or std::is_void_v<Right>)
    {
        return false;
    }
    else
    {
        return std::is_signed_v<Left> != std::is_signed_v<Right>;
    }
}();

/// Converts a value to the common type of a signed and an unsigned integer, which must match DataType::join.
/// C++ would convert the signed value to the unsigned type if the unsigned type has at least 32 bits.
/// Smaller unsigned types become an int in C++, too.
template <typename Other, typename T>
auto toCommonType(const T& value)
{
    if constexpr (isSignedWithUnsigned<T, Other>)
    {
        using Unsigned = std::conditional_t<std::is_unsigned_v<typename IntegerOf<T>::Type>, T, Other>;
        if constexpr (sizeof(typename IntegerOf<Unsigned>::Type) >= sizeof(int32_t))
        {
            return static_cast<nautilus::val<int64_t>>(value);
        }
        else
        {
            return value;
        }
    }
    else
    {
        return value;
    }
}

/// Compares two VarVal operands, comparing mathematical values for mixed-sign integers.
/// No integer type holds both negative values and all UINT64 values,
/// so signed-vs-UINT64 handles negative values separately and compares non-negative values as uint64_t.
/// Other mixed-sign integer pairs are converted to their signed common type.
template <typename LHS, typename RHS, typename Comparison>
auto compare(const LHS& lhs, const RHS& rhs, const Comparison& comparison)
{
    if constexpr (isSignedWithUnsigned<LHS, RHS>)
    {
        using Left = IntegerOf<LHS>::Type;
        using Right = IntegerOf<RHS>::Type;
        if constexpr (std::is_same_v<Left, uint64_t>)
        {
            const auto isNegative = rhs < nautilus::val<Right>(0);
            const auto result = comparison(lhs, static_cast<nautilus::val<uint64_t>>(rhs));
            if constexpr (Comparison{}(0, -1))
            {
                return isNegative or result;
            }
            else
            {
                return not isNegative and result;
            }
        }
        else if constexpr (std::is_same_v<Right, uint64_t>)
        {
            const auto isNegative = lhs < nautilus::val<Left>(0);
            const auto result = comparison(static_cast<nautilus::val<uint64_t>>(lhs), rhs);
            if constexpr (Comparison{}(-1, 0))
            {
                return isNegative or result;
            }
            else
            {
                return not isNegative and result;
            }
        }
        else
        {
            return comparison(toCommonType<RHS>(lhs), toCommonType<LHS>(rhs));
        }
    }
    else
    {
        return comparison(lhs, rhs);
    }
}

/// Ends the query if the condition is true and the result is not NULL.
/// The operands of a NULL result can have any value.
template <typename Error>
void throwIf(const nautilus::val<bool>& condition, const bool nullable, const nautilus::val<bool>& isNull, Error error)
{
    if (nullable)
    {
        if (condition and not isNull)
        {
            nautilus::invoke(+error);
        }
    }
    else
    {
        if (condition)
        {
            nautilus::invoke(+error);
        }
    }
}

/// Converts an operand to the common type and ends the query if the value of a UINT64 does not fit into it.
template <typename Other, typename T>
auto toCommonTypeChecked(const T& value, const bool nullable, const nautilus::val<bool>& isNull)
{
    auto converted = toCommonType<Other>(value);
    if constexpr (isSignedWithUnsigned<T, Other> and std::is_same_v<typename IntegerOf<T>::Type, uint64_t>)
    {
        throwIf(
            converted < nautilus::val<int64_t>(0),
            nullable,
            isNull,
            [] { throw ArithmeticalError("A UINT64 value is too large for arithmetic with a signed integer"); });
    }
    return converted;
}

struct Addition
{
    static auto apply(const auto& lhs, const auto& rhs) { return lhs + rhs; }

    static nautilus::val<bool>
    overflows(const nautilus::val<int64_t>& lhs, const nautilus::val<int64_t>& rhs, const nautilus::val<int64_t>& result)
    {
        /// Both operands have the same sign, and the result has another sign.
        return ((lhs ^ result) & (rhs ^ result)) < nautilus::val<int64_t>(0);
    }

    static nautilus::val<bool>
    overflows(const nautilus::val<uint64_t>& lhs, const nautilus::val<uint64_t>&, const nautilus::val<uint64_t>& result)
    {
        return result < lhs;
    }
};

struct Subtraction
{
    static auto apply(const auto& lhs, const auto& rhs) { return lhs - rhs; }

    static nautilus::val<bool>
    overflows(const nautilus::val<int64_t>& lhs, const nautilus::val<int64_t>& rhs, const nautilus::val<int64_t>& result)
    {
        /// The operands have different signs, and the result does not have the sign of the left operand.
        return ((lhs ^ rhs) & (lhs ^ result)) < nautilus::val<int64_t>(0);
    }

    static nautilus::val<bool>
    overflows(const nautilus::val<uint64_t>& lhs, const nautilus::val<uint64_t>& rhs, const nautilus::val<uint64_t>&)
    {
        return lhs < rhs;
    }
};

struct Multiplication
{
    static auto apply(const auto& lhs, const auto& rhs) { return lhs * rhs; }

    template <typename T>
    static nautilus::val<bool> overflows(const nautilus::val<T>& lhs, const nautilus::val<T>& rhs, const nautilus::val<T>&)
    {
        static_assert(sizeof(T) == sizeof(int64_t));
        /// Nautilus has no 128-bit integer or overflow intrinsic, so 64-bit multiplication falls back to __builtin_mul_overflow.
        /// The product of two 32-bit values always fits in 64 bits, so only operands outside that range need the call.
        using Half = std::conditional_t<std::is_signed_v<T>, int32_t, uint32_t>;
        const auto fitsHalf
            = [](const nautilus::val<T>& value) { return static_cast<nautilus::val<T>>(static_cast<nautilus::val<Half>>(value)) == value; };
        nautilus::val<bool> overflow = false;
        if (not(fitsHalf(lhs) and fitsHalf(rhs)))
        {
            overflow = nautilus::invoke(
                +[](const T left, const T right)
                {
                    T product;
                    return __builtin_mul_overflow(left, right, &product);
                },
                lhs,
                rhs);
        }
        return overflow;
    }
};

/// Calculates the result in the common type of the operands (matching DataType::join).
/// Ends the query with ArithmeticalError if an integer result does not fit into that type.
template <typename Operation, typename LHS, typename RHS>
auto calculate(const LHS& lhs, const RHS& rhs, const bool nullable, const nautilus::val<bool>& isNull)
{
    const auto left = toCommonTypeChecked<RHS>(lhs, nullable, isNull);
    const auto right = toCommonTypeChecked<LHS>(rhs, nullable, isNull);
    using ResultVal = std::remove_cvref_t<decltype(Operation::apply(left, right))>;
    using Result = IntegerOf<ResultVal>::Type;
    if constexpr (std::is_void_v<Result>)
    {
        return Operation::apply(left, right);
    }
    else
    {
        constexpr auto throwOverflow
            = [] { throw ArithmeticalError("The result of an arithmetic operation does not fit into its data type"); };
        if constexpr (sizeof(Result) < sizeof(int64_t))
        {
            /// 64 bits hold each result of two operands with 32 bits.
            /// A negative result of an unsigned subtraction wraps to a large value.
            using Wide = nautilus::val<std::conditional_t<std::is_signed_v<Result>, int64_t, uint64_t>>;
            const Wide wideResult = Operation::apply(static_cast<Wide>(left), static_cast<Wide>(right));
            auto result = static_cast<ResultVal>(wideResult);
            throwIf(static_cast<Wide>(result) != wideResult, nullable, isNull, throwOverflow);
            return result;
        }
        else
        {
            /// Signed overflow is undefined in C++, so the operation runs on unsigned integers.
            using Unsigned = nautilus::val<uint64_t>;
            const auto wideLeft = static_cast<ResultVal>(left);
            const auto wideRight = static_cast<ResultVal>(right);
            auto result = static_cast<ResultVal>(Operation::apply(static_cast<Unsigned>(wideLeft), static_cast<Unsigned>(wideRight)));
            throwIf(Operation::overflows(wideLeft, wideRight, result), nullable, isNull, throwOverflow);
            return result;
        }
    }
}

/// The smallest value of a signed type divided by -1 does not fit into the type.
/// The CPU instruction would end the process.
template <typename LHS, typename RHS>
void checkQuotient(const LHS& lhs, const RHS& rhs, const bool nullable, const nautilus::val<bool>& isNull)
{
    if constexpr (not std::is_void_v<typename IntegerOf<LHS>::Type> and not std::is_void_v<typename IntegerOf<RHS>::Type>)
    {
        using Result = IntegerOf<std::remove_cvref_t<decltype(lhs / rhs)>>::Type;
        if constexpr (std::is_signed_v<Result>)
        {
            const nautilus::val<Result> smallest = std::numeric_limits<Result>::min();
            const nautilus::val<Result> minusOne = -1;
            throwIf(
                static_cast<nautilus::val<Result>>(lhs) == smallest and static_cast<nautilus::val<Result>>(rhs) == minusOne,
                nullable,
                isNull,
                [] { throw ArithmeticalError("The result of a division does not fit into its data type"); });
        }
    }
}

/// x % -1 is 0 for all x, as x % 1 is.
/// The CPU instruction would end the process for the smallest value of a signed type.
template <typename T>
auto withoutMinusOne(const T& divisor)
{
    using Integer = IntegerOf<T>::Type;
    if constexpr (std::is_void_v<Integer> or std::is_unsigned_v<Integer>)
    {
        return divisor;
    }
    else
    {
        return T{nautilus::select(divisor == T{static_cast<Integer>(-1)}, T{static_cast<Integer>(1)}, divisor)};
    }
}
}

/// The expression calculates the result from the operands lhsVal and rhsVal.
#define DEFINE_OPERATOR_VAR_VAL_BINARY_WITH(operatorName, op, expression) \
    VarVal VarVal::operatorName(const VarVal& other) const \
    { \
        return std::visit( \
            [leftIsNullable = this->isNullable(), \
             rightIsNullable = other.isNullable(), \
             leftIsNull = this->isNull(), \
             rightIsNull = other.isNull()]<typename LHS, typename RHS>(const LHS& lhsVal, const RHS& rhsVal) \
            { \
                if constexpr (requires(LHS lhs, RHS rhs) { lhs op rhs; }) \
                { \
                    const auto result = expression; \
                    if (leftIsNullable or rightIsNullable) \
                    { \
                        using ResultType = std::remove_const_t<decltype(result)>; \
                        const auto newValue = nautilus::select(leftIsNull or rightIsNull, ResultType{0}, result); \
                        return VarVal{newValue, true, leftIsNull or rightIsNull}; \
                    } \
                    return VarVal{result, false, false}; \
                } \
                else \
                { \
                    throw UnknownOperation("VarVal operation not implemented: {} " #op " {}", NAMEOF_TYPE(LHS), NAMEOF_TYPE(RHS)); \
                    return VarVal{lhsVal, true, true}; \
                } \
            }, \
            this->value, \
            other.value); \
    }
#define DEFINE_OPERATOR_VAR_VAL_BINARY(operatorName, op) DEFINE_OPERATOR_VAR_VAL_BINARY_WITH(operatorName, op, lhsVal op rhsVal)
#define DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operatorName, op, operation) \
    DEFINE_OPERATOR_VAR_VAL_BINARY_WITH( \
        operatorName, op, calculate<operation>(lhsVal, rhsVal, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull))
#define DEFINE_OPERATOR_VAR_VAL_COMPARISON(operatorName, op) \
    DEFINE_OPERATOR_VAR_VAL_BINARY_WITH( \
        operatorName, op, compare(lhsVal, rhsVal, [](const auto& left, const auto& right) { return left op right; }))
#define DEFINE_OPERATOR_VAR_VAL_UNARY(operatorName, op) \
    VarVal VarVal::operatorName() const \
    { \
        return std::visit( \
            [isNullable = isNullable(), isNull = isNull()]<typename RHS>(const RHS& rhsVal) \
            { \
                if constexpr (!requires(RHS rhs) { op rhs; }) \
                { \
                    throw UnknownOperation("VarVal operation not implemented: " #op "{}", NAMEOF_TYPE(RHS)); \
                    return VarVal{detail::var_val_t(rhsVal), true, false}; \
                } \
                else \
                { \
                    if (isNullable) \
                    { \
                        using ResultType = decltype(op rhsVal); \
                        const auto newValue = nautilus::select(isNull, ResultType{0}, op rhsVal); \
                        return VarVal{newValue, true, isNull}; \
                    } \
                    return VarVal{op rhsVal, false, false}; \
                } \
            }, \
            this->value); \
    }

/// Division cannot use the generic binary macro because zero divisors and signed INT_MIN / -1 must raise ArithmeticalError,
/// and NULL results must substitute a safe denominator, because nautilus::select evaluates the division for them, too.
VarVal VarVal::operator/(const VarVal& other) const
{
    return std::visit(
        [leftIsNullable = this->isNullable(),
         rightIsNullable = other.isNullable(),
         leftIsNull = this->isNull(),
         rightIsNull = other.isNull()]<typename LHS, typename RHS>(const LHS& originalLhs, const RHS& originalRhs)
        {
            if constexpr (requires(LHS l, RHS r) { l / r; })
            {
                const auto lhsVal = toCommonTypeChecked<RHS>(originalLhs, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull);
                const auto rhsVal = toCommonTypeChecked<LHS>(originalRhs, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull);
                using Divisor = std::remove_const_t<decltype(rhsVal)>;
                checkQuotient(lhsVal, rhsVal, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull);
                /// A floating-point division by zero does not trap, its result is infinity or NaN.
                /// NOTE: It still raises the error if an operand is nullable.
                constexpr bool isIntegerDivision
                    = not std::is_void_v<typename IntegerOf<LHS>::Type> and not std::is_void_v<typename IntegerOf<RHS>::Type>;
                if (isIntegerDivision or leftIsNullable or rightIsNullable)
                {
                    throwIf(rhsVal == Divisor{0}, rightIsNullable, rightIsNull, [] { throw ArithmeticalError("Can not divide by zero!"); });
                }
                if (leftIsNullable or rightIsNullable)
                {
                    /// Use 1 as denominator when the result is NULL,
                    /// so arbitrary raw bits cannot trigger division by zero or INT_MIN / -1.
                    const auto safeDenominator = nautilus::select(rhsVal == Divisor{0} or leftIsNull or rightIsNull, Divisor{1}, rhsVal);
                    using ResultType = decltype(lhsVal / rhsVal);
                    const auto newValue = nautilus::select(leftIsNull or rightIsNull, ResultType{0}, lhsVal / safeDenominator);
                    return VarVal{newValue, true, leftIsNull or rightIsNull};
                }
                return VarVal{lhsVal / rhsVal, false, false};
            }
            else
            {
                throw UnknownOperation(
                    std::string("VarVal operation not implemented: ") + " " + +" " + typeid(LHS).name() + " " + typeid(RHS).name());
                return VarVal{originalLhs, true, true};
            }
        },
        this->value,
        other.value);
}

/// Modulo cannot use the generic binary macro because zero divisors must raise ArithmeticalError,
/// signed divisors of -1 must be rewritten to 1 to avoid trapping on INT_MIN % -1,
/// and NULL results must substitute a safe denominator, because nautilus::select evaluates the remainder for them, too.
VarVal VarVal::operator%(const VarVal& other) const
{
    return std::visit(
        [leftIsNullable = this->isNullable(),
         rightIsNullable = other.isNullable(),
         leftIsNull = this->isNull(),
         rightIsNull = other.isNull()]<typename LHS, typename RHS>(const LHS& originalLhs, const RHS& originalRhs)
        {
            if constexpr (requires(LHS l, RHS r) { l % r; })
            {
                const auto lhsVal = toCommonTypeChecked<RHS>(originalLhs, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull);
                const auto rhsVal
                    = withoutMinusOne(toCommonTypeChecked<LHS>(originalRhs, leftIsNullable or rightIsNullable, leftIsNull or rightIsNull));
                using Divisor = std::remove_const_t<decltype(rhsVal)>;
                throwIf(rhsVal == Divisor{0}, rightIsNullable, rightIsNull, [] { throw ArithmeticalError("Can not modulo by zero!"); });
                if (leftIsNullable or rightIsNullable)
                {
                    /// Using safe denominator if it is zero and rhs is null
                    const auto safeDenominator = nautilus::select(rhsVal == Divisor{0}, Divisor{1}, rhsVal);
                    using ResultType = decltype(lhsVal % rhsVal);
                    const auto newValue = nautilus::select(leftIsNull or rightIsNull, ResultType{0}, lhsVal % safeDenominator);
                    return VarVal{newValue, true, leftIsNull or rightIsNull};
                }
                return VarVal{lhsVal % rhsVal, false, false};
            }
            else
            {
                throw UnknownOperation(
                    std::string("VarVal operation not implemented: ") + " " + +" " + typeid(LHS).name() + " " + typeid(RHS).name());
                return VarVal{originalLhs, true, true};
            }
        },
        this->value,
        other.value);
}

/// Defining operations on VarVal. In the macro, we use std::variant and std::visit to automatically call the already
/// existing operations on the underlying nautilus::val<> data types.
/// For the VarSizedDataType, we define custom operations in the class itself.
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator+, +, Addition);
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator-, -, Subtraction);
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator*, *, Multiplication);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator==, ==);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator!=, !=);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator&&, &&);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator||, ||);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator<, <);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator>, >);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator<=, <=);
DEFINE_OPERATOR_VAR_VAL_COMPARISON(operator>=, >=);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator&, &);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator|, |);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator^, ^);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator<<, <<);
DEFINE_OPERATOR_VAR_VAL_BINARY(operator>>, >>);
DEFINE_OPERATOR_VAR_VAL_UNARY(operator!, !);
}
