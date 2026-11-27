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
#include <Interface/VarsizedResolver.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>

#include <DataTypes/DataTypesUtil.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES
{
VarSizedLoadFn inlineVarSizedLoader()
{
    return [](const nautilus::val<int8_t*>& slot) -> std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>>
    {
        const nautilus::val<int8_t*> ptr = readValueFromMemRef<int8_t*>(slot);
        const nautilus::val<uint64_t> size = readValueFromMemRef<uint64_t>(slot + nautilus::val<size_t>(sizeof(int8_t*)));
        return {ptr, size};
    };
}

VarSizedStoreFn inlineVarSizedStore()
{
    return
        [](const nautilus::val<int8_t*>& slot, const nautilus::val<int8_t*>& varsizedContent, const nautilus::val<uint64_t>& varsizedSize)
    {
        *static_cast<nautilus::val<int8_t**>>(slot) = varsizedContent;
        *static_cast<nautilus::val<uint64_t*>>(slot + nautilus::val<size_t>(sizeof(int8_t*))) = varsizedSize;
    };
}
}
