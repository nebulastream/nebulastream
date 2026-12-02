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
#include <functional>
#include <memory>
#include <string>
#include <type_traits>
#include <typeindex>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Util/Reflection/ReflectionCore.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <rfl/Generic.hpp>
#include <rfl/json/read.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Batch-scoped, non-concurrent side-table and identity bookkeeping for shared-pointer deserialization.
class SharedPointerDeserializationState
{
    struct Entry
    {
        /// An empty deserializedValue marks a definition currently being constructed (cycles are rejected).
        std::shared_ptr<void> deserializedValue;
        std::type_index type;
    };

    std::unordered_map<int64_t, std::string> rawDefinitions;
    std::unordered_map<int64_t, Entry> deserialized;

public:
    SharedPointerDeserializationState() = default;

    explicit SharedPointerDeserializationState(const SharedPointerSerializationState& serialized)
    {
        addDefinitions(serialized.getDefinitions());
    }

    template <typename Map>
    void addDefinitions(const Map& incoming)
    {
        for (const auto& [id, serializedValue] : incoming)
        {
            if (id <= 0)
            {
                throw CannotDeserialize("Shared pointer id must be a positive integer");
            }
            if (const auto [it, inserted] = rawDefinitions.emplace(id, serializedValue); !inserted && it->second != serializedValue)
            {
                throw CannotDeserialize("Conflicting definition for shared pointer id {}", id);
            }
        }
    }

    /// Reuse or lazily construct one shared deserializedValue from the registered side-table definitions.
    template <typename T, typename Factory>
    [[nodiscard]] std::shared_ptr<T> resolve(int64_t id, Factory&& factory)
    {
        static_assert(!std::is_const_v<T>);
        if (id <= 0)
        {
            throw CannotDeserialize("Shared pointer id must be a positive integer");
        }
        const auto type = std::type_index{typeid(T)};
        if (const auto found = deserialized.find(id); found != deserialized.end())
        {
            const auto& entry = found->second;
            if (entry.type != type)
            {
                throw CannotDeserialize("Shared pointer id {} reused with incompatible pointee type", id);
            }
            if (!entry.deserializedValue)
            {
                throw CannotDeserialize("Cycles in shared pointer reflection are not supported");
            }
            return std::static_pointer_cast<T>(entry.deserializedValue);
        }

        const auto rawIt = rawDefinitions.find(id);
        if (rawIt == rawDefinitions.end())
        {
            throw CannotDeserialize("Missing definition for shared pointer id {}", id);
        }
        auto parsed = rfl::json::read<rfl::Generic>(rawIt->second);
        if (!parsed.has_value())
        {
            throw CannotDeserialize("Invalid definition for shared pointer id {}: {}", id, parsed.error().what());
        }

        deserialized.emplace(id, Entry{.deserializedValue = nullptr, .type = type});
        try
        {
            std::shared_ptr<T> result = std::invoke(std::forward<Factory>(factory), Reflected{std::move(*parsed)});
            if (!result)
            {
                throw CannotDeserialize("Shared pointer construction returned null for id {}", id);
            }
            deserialized.at(id).deserializedValue = std::move(result);
            return std::static_pointer_cast<T>(deserialized.at(id).deserializedValue);
        }
        catch (...)
        {
            deserialized.erase(id);
            throw;
        }
    }

    /// Return completed, unique objects whose exact unqualified pointee type is T.
    template <typename T>
    [[nodiscard]] std::vector<std::shared_ptr<T>> getObjects() const
    {
        using Pointee = std::remove_const_t<T>;
        std::vector<std::shared_ptr<T>> objects;
        for (const auto& [id, entry] : deserialized)
        {
            static_cast<void>(id);
            if (entry.deserializedValue && entry.type == std::type_index{typeid(Pointee)})
            {
                objects.push_back(std::static_pointer_cast<T>(entry.deserializedValue));
            }
        }
        return objects;
    }
};

}
