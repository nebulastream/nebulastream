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
#include <limits>
#include <memory>
#include <type_traits>
#include <typeindex>
#include <utility>

#include <Util/Reflection/ReflectionCore.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <folly/ScopeGuard.h>
#include <rfl/json/write.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Each unique pointee is reflected once into SharedPointerSerializationState's side-table
/// and referenced on the wire by integer ID. Readers pre-populate SharedPointerDeserializationState
/// with the side-table map and lazily materialize shared values in any traversal order.
/// Cycles and incompatible pointee types at the same address are rejected. Const and mutable views share identity.
template <typename T>
struct Reflector<std::shared_ptr<T>>
{
    using ContextType = std::shared_ptr<SharedPointerSerializationState>;

    explicit Reflector(ContextType state) : state(std::move(state)) { }

    Reflected operator()(const std::shared_ptr<T>& value, const ReflectionContext& ctx) const
    {
        static_assert(!std::is_array_v<T> && !std::is_void_v<T> && !std::is_volatile_v<T>);
        if (!state)
        {
            throw CannotSerialize("Shared pointer serialization state must not be null");
        }
        if (!value)
        {
            return Reflected{};
        }

        using Pointee = std::remove_const_t<T>;
        auto& identities = *state;
        const auto* identity = value.get();
        if (const auto found = identities.entries.find(identity); found != identities.entries.end())
        {
            const auto& entry = found->second;
            if (entry.type != std::type_index{typeid(Pointee)})
            {
                throw CannotSerialize("Shared pointer address reused with incompatible pointee type");
            }
            if (entry.active)
            {
                throw CannotSerialize("Cycles in shared pointer reflection are not supported");
            }
            return ctx.reflect(entry.id);
        }

        if (identities.nextId == std::numeric_limits<int64_t>::max())
        {
            throw CannotSerialize("Shared pointer identity space exhausted");
        }
        const int64_t id = identities.nextId++;
        identities.entries.emplace(
            identity,
            SharedPointerSerializationState::Entry{
                .serializingValue = value, .type = std::type_index{typeid(Pointee)}, .id = id, .active = true});

        bool committed = false;
        auto guard = folly::makeGuard(
            [&identities, identity, &committed]() noexcept
            {
                if (!committed)
                {
                    identities.entries.erase(identity);
                }
            });

        const auto definition = ctx.reflect<Pointee>(*value);
        identities.definitions.emplace(id, rfl::json::write(*definition));
        identities.entries.at(identity).active = false;
        committed = true;
        return ctx.reflect(id);
    }

private:
    ContextType state;
};

template <typename T>
struct Unreflector<std::shared_ptr<T>>
{
    using ContextType = std::shared_ptr<SharedPointerDeserializationState>;

    explicit Unreflector(ContextType state) : state(std::move(state)) { }

    std::shared_ptr<T> operator()(const Reflected& data, const ReflectionContext& ctx) const
    {
        static_assert(!std::is_array_v<T> && !std::is_void_v<T> && !std::is_volatile_v<T>);
        if (!state)
        {
            throw CannotDeserialize("Shared pointer deserialization state must not be null");
        }
        if (data.isEmpty())
        {
            return nullptr;
        }
        const auto id = ctx.unreflect<int64_t>(data);
        using Pointee = std::remove_const_t<T>;
        return state->template resolve<Pointee>(
            id, [&ctx](const Reflected& definition) { return std::make_shared<Pointee>(ctx.unreflect<Pointee>(definition)); });
    }

private:
    ContextType state;
};

}
