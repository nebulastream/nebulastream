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

#include <functional>

#include <Functions/PhysicalFunction.hpp>
#include <Types/NESType.hpp>

namespace NES
{
struct PluginDescriptor;

/// Open external `TypeTrait` attached to `NESType`s whose constant `NESValue`s can be lowered into
/// executable `PhysicalFunction` nodes by `FunctionProvider::lowerConstantFunction`.
///
/// Plugins introducing new scalar `NESType`s can attach this trait externally; `OptionalType(T)`
/// automatically inherits it through the `NES.OptionalConstantLowering` derived trait rule.
struct ConstantLoweringTypeTrait
{
    std::function<PhysicalFunction(const NESValue& value, bool nullable, bool isNull)> lowerConstant;
};

/// Populates `descriptor` with external `ConstantLoweringTypeTrait` provisions for all built-in
/// scalar `NESType`s and the derived `OptionalType(T)` lifting rule.
void describeConstantLoweringTypeTraits(PluginDescriptor& descriptor);

/// Idempotent lazy fallback for standalone unit tests that invoke `FunctionProvider::lowerConstantFunction`
/// without calling `PluginLoader::loadBuiltinPlugins()`.
void ensureConstantLoweringTypeTraitsRegistered();

}
