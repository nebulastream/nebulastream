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

#include <cstdint>
#include <utility>
#include <variant>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Util/Logger/Logger.hpp>
#include <nautilus/select.hpp>
#include <nautilus/std/ostream.h>
#include <nautilus/std/sstream.h>
#include <nautilus/std/string.h>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>
#include <ErrorHandling.hpp>
#include <nameof.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_concepts.hpp>

namespace NES
{
namespace detail
{
template <typename... T>
using var_val_helper = std::variant<VariableSizedData, nautilus::val<T>...>;
using var_val_t = var_val_helper<bool, uint8_t, uint16_t, uint32_t, uint64_t, int8_t, int16_t, int32_t, int64_t, float, double, char>;


/// Lookup if a T is in a Variant
template <class T, class U>
struct is_one_of;

template <class T, class... Ts>
struct is_one_of<T, std::variant<Ts...>> : std::bool_constant<(std::is_same_v<T, Ts> || ...)>
{
};
}

/// This class is the base class for all data types in our Nautilus-Backend.
/// It sits on top of the nautilus library and its val<> data type.
/// We derive all specific data types, e.g., variable and fixed data types, from this base class.
/// This class provides all functionality so that a developer does not have to know of any nautilus::val<> and how to work with them.
class VarVal
{
public:
    /// Construct a VarVal object from memory
    static VarVal readNonNullableVarValFromMemory(const nautilus::val<int8_t*>& memRef, DataType type);
    static VarVal readVarValFromMemory(const nautilus::val<int8_t*>& memRef, DataType type, const nautilus::val<bool>& null);
    static VarVal select(const nautilus::val<bool>& condition, const VarVal& trueValue, const VarVal& falseValue);

    /// Construct a VarVal object for example via VarVal(32)
    template <typename T>
    explicit VarVal(const T value, const bool nullable, const nautilus::val<bool>& null)
    requires(detail::is_one_of<nautilus::val<T>, detail::var_val_t>::value)
        : value(nautilus::val<T>(value)), null(null), nullable(nullable)
    {
    }

    /// NOLINTBEGIN(google-explicit-constructor)
    template <typename T>
    explicit VarVal(const T value)
    requires(detail::is_one_of<nautilus::val<T>, detail::var_val_t>::value)
        : value(nautilus::val<T>(value)), null(false), nullable(false)
    {
    }

    /// Construct via VarVal(nautilus::val<int>(32)), also allows conversion from static to dynamic
    template <typename T>
    VarVal(const nautilus::val<T> value, const bool nullable, const nautilus::val<bool>& null)
    requires(detail::is_one_of<nautilus::val<T>, detail::var_val_t>::value)
        : value(value), null(null), nullable(nullable)
    {
    }

    template <typename T>
    VarVal(const nautilus::val<T> value)
    requires(detail::is_one_of<nautilus::val<T>, detail::var_val_t>::value)
        : value(value), null(false), nullable(false)
    {
    }

    /// Construct a VarVal object for all other types that are part of var_val_helper but are not wrapped
    /// in a nautilus::val<> can be constructed via this constructor, e.g, VarVal(VariableSize).
    template <typename T>
    requires(detail::is_one_of<T, detail::var_val_t>::value)
    VarVal(const T value, const bool nullable, const nautilus::val<bool>& null) : value(value), null(null), nullable(nullable)
    {
    }

    template <typename T>
    requires(detail::is_one_of<T, detail::var_val_t>::value)
    VarVal(const T value) : value(value), null(false), nullable(false)
    {
    }

    /// NOLINTEND(google-explicit-constructor)

    VarVal(const VarVal& other) = default;
    VarVal(VarVal&& other) noexcept;
    VarVal& operator=(const VarVal& other);
    VarVal& operator=(VarVal&& other); /// NOLINT, as we need to have the option of throwing
    explicit operator bool() const;
    friend nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& os, const VarVal& varVal);

    /// Casts the underlying value to the given type T1. castToType() or getRawValueAs<T>() should be the only way how the underlying value can be accessed.
    template <typename T1>
    T1 getRawValueAs() const
    {
        /// If the underlying value is the same type as T1, we can return it directly.
        if (std::holds_alternative<T1>(value))
        {
            return std::get<T1>(value);
        }

        return std::visit(
            []<typename T0>(T0&& underlyingValue) -> T1
            {
                using removedCVRefT0 = std::remove_cvref_t<T0>;
                using removedCVRefT1 = std::remove_cvref_t<T1>;
                if constexpr (std::is_same_v<removedCVRefT0, VariableSizedData> || std::is_same_v<removedCVRefT1, VariableSizedData>)
                {
                    throw UnknownOperation("Cannot cast VariableSizedData to anything else.");
                }
                else
                {
                    return static_cast<T1>(underlyingValue);
                }
            },
            value);
    }

    /// Casts the underlying value to the provided type. castToType() or getRawValueAs<T>() should be the only way how the underlying value can be accessed.
    [[nodiscard]] VarVal castToType(DataType::Type type) const;

    template <typename T>
    VarVal customVisit(T t) const
    {
        return std::visit(t, value);
    }

    VarVal operator+(const VarVal& other) const;
    VarVal operator-(const VarVal& other) const;
    VarVal operator*(const VarVal& other) const;
    VarVal operator/(const VarVal& other) const;
    VarVal operator%(const VarVal& other) const;
    VarVal operator==(const VarVal& other) const;
    VarVal operator!=(const VarVal& other) const;
    VarVal operator&&(const VarVal& other) const;
    VarVal operator||(const VarVal& other) const;
    VarVal operator<(const VarVal& other) const;
    VarVal operator>(const VarVal& other) const;
    VarVal operator<=(const VarVal& other) const;
    VarVal operator>=(const VarVal& other) const;
    VarVal operator&(const VarVal& other) const;
    VarVal operator|(const VarVal& other) const;
    VarVal operator^(const VarVal& other) const;
    VarVal operator<<(const VarVal& other) const;
    VarVal operator>>(const VarVal& other) const;
    VarVal operator!() const;

    /// Writes the underlying value to the given memory reference.
    /// We call the operator= after the cast to the underlying type.
    /// This method does NOT take care of writing a potential null value, as this is taken care in the TupleBufferRef.
    void writeToMemory(const nautilus::val<int8_t*>& memRef) const;
    [[nodiscard]] nautilus::val<bool> isNull() const;
    [[nodiscard]] bool isNullable() const;

protected:
    /// ReSharper disable once CppNonExplicitConvertingConstructor
    /// NOLINTBEGIN(google-explicit-constructor)
    VarVal(detail::var_val_t t, const bool nullable, const nautilus::val<bool>& null) : value(std::move(t)), null(null), nullable(nullable)
    {
    }

    VarVal(detail::var_val_t t) : value(std::move(t)), null(false), nullable(false) { }

    /// NOLINTEND(google-explicit-constructor)
    detail::var_val_t value;
    /// The divisor of / and % (VarValDivision.cpp), and the operators on it.
    [[nodiscard]] VarVal nonZeroDivisor(void (*onZero)()) const;
    VarVal divideBy(const VarVal& divisor) const;
    VarVal moduloBy(const VarVal& divisor) const;

    nautilus::val<bool> null;
    bool nullable; /// Allows us to not run the null code parts, if the VarVal is not nullable
};

static_assert(!std::is_default_constructible_v<VarVal>, "Should not be default constructible");
static_assert(std::is_constructible_v<VarVal, int32_t>, "Should be constructible from int32_t");
static_assert(std::is_constructible_v<VarVal, int32_t, bool, bool>, "Should be constructible from int32_t, VarVal::bool and bool");
static_assert(!std::is_constructible_v<VarVal, int32_t, bool>, "Should not be constructible from int32_t and bool");
static_assert(
    std::is_constructible_v<VarVal, VariableSizedData, bool, bool>, "Should be constructible from VariableSizedData, bool and bool");
static_assert(
    std::is_constructible_v<VarVal, nautilus::val<uint32_t>, bool, nautilus::val<bool>>,
    "Should be constructible from nautilus::val<uint32_t> and nautilus::val<bool>");
static_assert(std::is_convertible_v<nautilus::val<uint32_t>, VarVal>, "Should allow conversion from nautilus::val<uint32_t> to VarVal");
static_assert(
    std::is_constructible_v<VarVal, VariableSizedData, bool, nautilus::val<bool>>, "Should be constructible from VariableSizedData");
static_assert(std::is_convertible_v<VariableSizedData, VarVal>, "Should allow conversion from VariableSizedData to VarVal");
static_assert(!std::is_convertible_v<int32_t, VarVal>, "Should not allow conversion from underlying to VarVal");

nautilus::val<std::ostream>& operator<<(nautilus::val<std::ostream>& os, const VarVal& varVal);
}

/// The definitions of VarVal's operators (VarVal*.cpp): std::visit calls the operation of the underlying nautilus::val<>
/// types. They are spread over several files: in one file, compiling and clang-tidy's static analyzer took too long.
#define DEFINE_OPERATOR_VAR_VAL_BINARY(operatorName, op) \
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
                    if (leftIsNullable or rightIsNullable) \
                    { \
                        using ResultType = decltype(lhsVal op rhsVal); \
                        const auto newValue = nautilus::select(leftIsNull or rightIsNull, ResultType{0}, lhsVal op rhsVal); \
                        return VarVal{newValue, true, leftIsNull or rightIsNull}; \
                    } \
                    return VarVal{lhsVal op rhsVal, false, false}; \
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
