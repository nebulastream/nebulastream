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
#include <utility>

#include <nautilus/val.hpp>
#include <val_arith.hpp>
#include <val_base.hpp>
#include <val_ptr.hpp>

namespace NES
{
class VarVal;
/// Resolves the pointer and length of a var-sized payload (VARSIZED) from the 16-byte buffer slot that references it.
/// What the slot contains depends on the data structure the value lives in: A PagedVector page or TupleBuffer stores a
/// VariableSizedAccess (child index, offset, size) that must be resolved through the owning buffer,
/// whereas deserializer output and hash-maps store the pointer and length inline.
/// Composite values like StructData obtain the loader from the data structure they were read from, so these can swazzle the varsized pointers on-demand.
using VarSizedLoadFn = std::function<std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>>(nautilus::val<int8_t*> slot)>;

using VarSizedStoreFn = std::function<void(
    const nautilus::val<int8_t*>& slot, const nautilus::val<int8_t*>& varsizedContent, const nautilus::val<uint64_t>& varsizedSize)>;

/// Loader for the inlined ptr + size varsized representation.
/// The store is shallow: it does not copy the payload, which must outlive the slot.
/// Only use these for transient values, e.g., StructData created by deserializers or constants, never for persistent operator state
VarSizedLoadFn inlineVarSizedLoader();
VarSizedStoreFn inlineVarSizedStore();

}
