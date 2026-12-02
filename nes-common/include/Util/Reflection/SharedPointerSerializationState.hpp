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
#include <memory>
#include <string>
#include <typeindex>
#include <unordered_map>

namespace NES
{

template <typename T>
struct Reflector;

/// Batch-scoped identity and side-table bookkeeping for shared-pointer serialization.
class SharedPointerSerializationState
{
    struct Entry
    {
        std::shared_ptr<const void> serializingValue;
        std::type_index type;
        int64_t id;
        bool active = false;
    };

    int64_t nextId = 1;
    std::unordered_map<const void*, Entry> entries;
    std::unordered_map<int64_t, std::string> definitions;

    template <typename T>
    friend struct Reflector;

public:
    [[nodiscard]] const std::unordered_map<int64_t, std::string>& getDefinitions() const noexcept { return definitions; }
};

}
