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
#include <cstdint>
#include <functional>

#include <DataTypes/VarVal.hpp>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>

namespace NES
{
struct PluginDescriptor;

/// Open external `TypeTrait` attached to scalar `NESType`s that can be represented and manipulated
/// inside the Nautilus execution backend (`VarVal`).
///
/// Downstream layers and dynamic `.so` plugins can attach this trait to new `NESType`s without
/// modifying `VarVal` or `nes-nautilus`. Note that because `VarVal` stores a closed `std::variant`
/// of primitive `nautilus::val<T>` registers and `VariableSizedData`, custom plugin types must map
/// onto one of those underlying physical representations (e.g. fixed-width integer/float or
/// `VariableSizedData` byte buffers).
struct NautilusPhysicalTypeTrait
{
    size_t inlineSizeInBytes = 0;
    bool isVariableSized = false;
    bool isNullable = false;

    /// Reads an inline value from `memRef`. May be empty for variable-sized types that require
    /// buffer-provider indirection (e.g. `VarSizedType`).
    std::function<VarVal(const nautilus::val<int8_t*>& memRef, bool nullable, const nautilus::val<bool>& isNull)> readFromMemory;

    /// Casts an existing `VarVal` into this type's physical `VarVal` representation.
    std::function<VarVal(const VarVal& value)> castFrom;

    /// Optional minimum/maximum sentinel constructors (populated for ordered numeric types).
    std::function<VarVal()> createMinValue;
    std::function<VarVal()> createMaxValue;
};

/// Populates `descriptor` with external `NautilusPhysicalTypeTrait` provisions for all built-in
/// scalar `NESType`s and the derived `OptionalType(T)` lifting rule.
void describeNautilusPhysicalTypeTraits(PluginDescriptor& descriptor);

/// Idempotent lazy fallback for standalone unit tests that invoke `VarVal` / `createNautilusMinValue`
/// without calling `PluginLoader::loadBuiltinPlugins()`.
void ensureNautilusPhysicalTypeTraitsRegistered();

}
