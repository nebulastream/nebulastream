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
#include <cstddef>
#include <functional>
#include <memory>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/Reflection.hpp>

namespace NES
{
class AsyncCall;
class AsyncCallGraphBuilder;
class AsyncCallGraph;
class AsyncInputValues;

namespace detail
{
struct AsyncGraphScope;

struct ReflectedAsyncResultReference
{
    std::shared_ptr<const AsyncCall> producer;
    size_t output;
};
}

class InputFieldReference
{
public:
    [[nodiscard]] QualifiedIdentifier getField() const;
    [[nodiscard]] DataType getDataType() const;

private:
    friend class AsyncCallGraphBuilder;
    friend class AsyncInputAccessor;
    friend struct Reflector<InputFieldReference>;
    InputFieldReference(std::shared_ptr<const detail::AsyncGraphScope>, QualifiedIdentifier);
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    QualifiedIdentifier field;
};

class AsyncResultReference
{
public:
    [[nodiscard]] std::shared_ptr<const AsyncCall> getProducer() const;
    [[nodiscard]] size_t getOutputIndex() const;
    [[nodiscard]] DataType getDataType() const;

private:
    friend class AsyncCall;
    friend class AsyncInputAccessor;
    AsyncResultReference(std::shared_ptr<const AsyncCall>, size_t);
    std::shared_ptr<const AsyncCall> producer;
    size_t index;
};

using AsyncInputAccessorSource = std::variant<RuntimeValue, InputFieldReference, AsyncResultReference>;

class AsyncInputValues
{
public:
    AsyncInputValues() = default;

private:
    friend class AsyncInputAccessor;
    friend class AsyncCallGraph;
    AsyncInputValues(
        std::shared_ptr<const detail::AsyncGraphScope>,
        std::function<RuntimeValue(const InputFieldReference&)>,
        std::unordered_map<std::shared_ptr<const AsyncCall>, SharedRuntimeValues>);
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    std::function<RuntimeValue(const InputFieldReference&)> readInputField;
    std::unordered_map<std::shared_ptr<const AsyncCall>, SharedRuntimeValues> readyResults;
};

class AsyncInputAccessor
{
public:
    explicit AsyncInputAccessor(RuntimeValue value);
    explicit AsyncInputAccessor(InputFieldReference field);
    explicit AsyncInputAccessor(AsyncResultReference result);
    [[nodiscard]] DataType getDataType() const;
    [[nodiscard]] RuntimeValue operator()(const AsyncInputValues&) const;
    [[nodiscard]] std::shared_ptr<const AsyncCall> getProducer() const;
    [[nodiscard]] const AsyncInputAccessorSource& getSource() const;

private:
    AsyncInputAccessorSource source;
};

/// Scoped data for encoding references in an AsyncCallGraph or one concrete call's configuration.
struct AsyncReferenceSerializationContext
{
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    const std::vector<std::shared_ptr<const AsyncCall>>* dependencies = nullptr;
};

/// Scoped data for resolving references synchronously while an AsyncCallGraph is decoded.
struct AsyncReferenceDeserializationContext
{
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    AsyncCallGraphBuilder* builder = nullptr;
    const std::unordered_set<QualifiedIdentifier>* inputNames = nullptr;
    const std::vector<std::shared_ptr<const AsyncCall>>* declaredDependencies = nullptr;
};

template <>
struct Reflector<InputFieldReference>
{
    using ContextType = AsyncReferenceSerializationContext;

    explicit Reflector(ContextType state) : state(std::move(state)) { }

    Reflected operator()(const InputFieldReference&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Unreflector<InputFieldReference>
{
    using ContextType = AsyncReferenceDeserializationContext;

    explicit Unreflector(ContextType state) : state(std::move(state)) { }

    InputFieldReference operator()(const Reflected&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Reflector<AsyncResultReference>
{
    using ContextType = AsyncReferenceSerializationContext;

    explicit Reflector(ContextType state) : state(std::move(state)) { }

    Reflected operator()(const AsyncResultReference&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Unreflector<AsyncResultReference>
{
    using ContextType = AsyncReferenceDeserializationContext;

    explicit Unreflector(ContextType state) : state(std::move(state)) { }

    AsyncResultReference operator()(const Reflected&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Reflector<AsyncInputAccessor>
{
    Reflected operator()(const AsyncInputAccessor&, const ReflectionContext&) const;
};

template <>
struct Unreflector<AsyncInputAccessor>
{
    AsyncInputAccessor operator()(const Reflected&, const ReflectionContext&) const;
};
}
