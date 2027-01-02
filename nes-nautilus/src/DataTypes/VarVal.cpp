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
#define DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operatorName, op) \
    DEFINE_OPERATOR_VAR_VAL_BINARY_WITH(operatorName, op, toCommonType<RHS>(lhsVal) op toCommonType<LHS>(rhsVal))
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

/// With div, we might have a problem if we divide by 0 even though the VarVal is null. To handle this special case,
/// we create a custom method for this and do not use the #define for the other binary operators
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
                const auto lhsVal = toCommonType<RHS>(originalLhs);
                const auto rhsVal = toCommonType<LHS>(originalRhs);
                using Divisor = std::remove_const_t<decltype(rhsVal)>;
                if (leftIsNullable or rightIsNullable)
                {
                    if (rhsVal == Divisor{0} and not rightIsNull)
                    {
                        nautilus::invoke(+[] { throw ArithmeticalError("Can not divide by zero!"); });
                    }

                    /// Using safe denominator if it is zero and rhs is null
                    const auto safeDenominator = nautilus::select(rhsVal == Divisor{0}, Divisor{1}, rhsVal);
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

/// With mod, we might have a problem if we modulo by 0 even though the VarVal is null. To handle this special case,
/// we create a custom method for this and do not use the #define for the other binary operators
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
                const auto lhsVal = toCommonType<RHS>(originalLhs);
                const auto rhsVal = toCommonType<LHS>(originalRhs);
                using Divisor = std::remove_const_t<decltype(rhsVal)>;
                if (leftIsNullable or rightIsNullable)
                {
                    if (rhsVal == Divisor{0} and not rightIsNull)
                    {
                        nautilus::invoke(+[] { throw ArithmeticalError("Can not modulo by zero!"); });
                    }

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
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator+, +);
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator-, -);
DEFINE_OPERATOR_VAR_VAL_ARITHMETIC(operator*, *);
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
