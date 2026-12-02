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

#include <concepts>
#include <memory>
#include <optional>
#include <type_traits>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Operators/LogicalOperator.hpp> /// NOLINT(misc-include-cleaner) Complete LogicalOperator definition required by value parameters.
#include <Operators/LogicalOperatorFwd.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace detail
{
struct ErasedOperatorAsScalarFunction;
template <typename T>
struct OperatorAsScalarFunctionModel;

template <typename T>
struct IsTypedOperatorAsScalarFunction : std::false_type
{
};
}

template <typename T>
concept OperatorAsScalarFunctionConcept
    = requires(const T& syntax, const std::vector<LogicalFunction>& arguments, LogicalOperator child) {
          { syntax.inferResultName(arguments) } -> std::same_as<std::optional<Identifier>>;
          { syntax.inferResultType(arguments) } -> std::same_as<DataType>;
          { syntax.createOperator(std::move(child), arguments) } -> std::convertible_to<LogicalOperator>;
      }
    && (!requires(const T& syntax, const LogicalOperator& op) { syntax.getArgumentsFromOperator(op); }
        || requires(const T& syntax, const LogicalOperator& op) {
               { syntax.getArgumentsFromOperator(op) } -> std::same_as<std::optional<std::vector<LogicalFunction>>>;
           });

template <typename Checked = detail::ErasedOperatorAsScalarFunction>
struct TypedOperatorAsScalarFunction;
using OperatorAsScalarFunction = TypedOperatorAsScalarFunction<>;

namespace detail
{
struct ErasedOperatorAsScalarFunction
{
    virtual ~ErasedOperatorAsScalarFunction() = default;
    [[nodiscard]] virtual std::optional<Identifier> inferResultName(const std::vector<LogicalFunction>& arguments) const = 0;
    [[nodiscard]] virtual DataType inferResultType(const std::vector<LogicalFunction>& arguments) const = 0;
    [[nodiscard]] virtual LogicalOperator createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const = 0;
    [[nodiscard]] virtual std::optional<std::vector<LogicalFunction>> getArgumentsFromOperator(const LogicalOperator& op) const = 0;
};

template <typename T>
struct IsTypedOperatorAsScalarFunction<TypedOperatorAsScalarFunction<T>> : std::true_type
{
};
}

/// Type-erased wrapper around any concrete type satisfying OperatorAsScalarFunctionConcept.
template <typename Checked>
struct TypedOperatorAsScalarFunction
{
    template <typename T>
    requires(
        !detail::IsTypedOperatorAsScalarFunction<std::remove_cvref_t<T>>::value && OperatorAsScalarFunctionConcept<std::remove_cvref_t<T>>
        && (std::same_as<Checked, detail::ErasedOperatorAsScalarFunction> || std::same_as<Checked, std::remove_cvref_t<T>>))
    TypedOperatorAsScalarFunction(T&& value) /// NOLINT(google-explicit-constructor,bugprone-forwarding-reference-overload)
        : self(std::make_shared<const detail::OperatorAsScalarFunctionModel<std::remove_cvref_t<T>>>(std::forward<T>(value)))
    {
    }

    template <typename T>
    requires(OperatorAsScalarFunctionConcept<T> && std::same_as<Checked, detail::ErasedOperatorAsScalarFunction>)
    TypedOperatorAsScalarFunction(TypedOperatorAsScalarFunction<T> other) /// NOLINT(google-explicit-constructor)
        : self(std::move(other.self))
    {
        PRECONDITION(self != nullptr, "Cannot access a moved-from OperatorAsScalarFunction");
    }

    [[nodiscard]] const Checked& get() const
    {
        const auto& erased = getErased();
        if constexpr (std::same_as<Checked, detail::ErasedOperatorAsScalarFunction>)
        {
            return erased;
        }
        else
        {
            return static_cast<const detail::OperatorAsScalarFunctionModel<Checked>&>(erased).impl;
        }
    }

    [[nodiscard]] const Checked& operator*() const { return get(); }

    [[nodiscard]] const Checked* operator->() const { return &get(); }

    template <OperatorAsScalarFunctionConcept T>
    [[nodiscard]] std::optional<TypedOperatorAsScalarFunction<T>> tryGetAs() const
    {
        PRECONDITION(self != nullptr, "Cannot access a moved-from OperatorAsScalarFunction");
        if (std::dynamic_pointer_cast<const detail::OperatorAsScalarFunctionModel<T>>(self))
        {
            return TypedOperatorAsScalarFunction<T>{self};
        }
        return std::nullopt;
    }

    template <OperatorAsScalarFunctionConcept T>
    [[nodiscard]] TypedOperatorAsScalarFunction<T> getAs() const
    {
        auto result = tryGetAs<T>();
        PRECONDITION(result.has_value(), "Requested OperatorAsScalarFunction type does not match");
        return *result;
    }

    [[nodiscard]] std::optional<Identifier> inferResultName(const std::vector<LogicalFunction>& arguments) const
    {
        return getErased().inferResultName(arguments);
    }

    [[nodiscard]] DataType inferResultType(const std::vector<LogicalFunction>& arguments) const
    {
        return getErased().inferResultType(arguments);
    }

    [[nodiscard]] LogicalOperator createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const
    {
        return getErased().createOperator(std::move(child), arguments);
    }

    [[nodiscard]] std::optional<std::vector<LogicalFunction>> getArgumentsFromOperator(const LogicalOperator& op) const
    {
        return getErased().getArgumentsFromOperator(op);
    }

private:
    template <typename>
    friend struct TypedOperatorAsScalarFunction;

    [[nodiscard]] const detail::ErasedOperatorAsScalarFunction& getErased() const
    {
        PRECONDITION(self != nullptr, "Cannot access a moved-from OperatorAsScalarFunction");
        return *self;
    }

    explicit TypedOperatorAsScalarFunction(std::shared_ptr<const detail::ErasedOperatorAsScalarFunction> value) : self(std::move(value)) { }

    std::shared_ptr<const detail::ErasedOperatorAsScalarFunction> self;
};

namespace detail
{
template <typename T>
struct OperatorAsScalarFunctionModel final : ErasedOperatorAsScalarFunction
{
    T impl;

    explicit OperatorAsScalarFunctionModel(T value) : impl(std::move(value)) { }

    [[nodiscard]] std::optional<Identifier> inferResultName(const std::vector<LogicalFunction>& arguments) const override
    {
        return impl.inferResultName(arguments);
    }

    [[nodiscard]] DataType inferResultType(const std::vector<LogicalFunction>& arguments) const override
    {
        return impl.inferResultType(arguments);
    }

    [[nodiscard]] LogicalOperator createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const override
    {
        return LogicalOperator{impl.createOperator(std::move(child), arguments)};
    }

    [[nodiscard]] std::optional<std::vector<LogicalFunction>> getArgumentsFromOperator(const LogicalOperator& op) const override
    {
        if constexpr (requires { impl.getArgumentsFromOperator(op); })
        {
            return impl.getArgumentsFromOperator(op);
        }
        else
        {
            return std::nullopt;
        }
    }
};
}
}
