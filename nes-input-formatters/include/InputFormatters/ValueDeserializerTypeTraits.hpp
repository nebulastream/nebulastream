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

#include <string>

namespace NES
{
struct PluginDescriptor;

/// Open external `TypeTrait` mapping a scalar `NESType` to its default `ValueDeserializerRegistry` key.
/// Formatters (such as CSV, JSON, or plugin formatters) fall back to this trait whenever no
/// per-field override or format-specific trait overrides the codec for that type.
struct DefaultValueDeserializerTypeTrait
{
    std::string deserializerKey;
};

/// Populates `descriptor` with `DefaultValueDeserializerTypeTrait` entries for all built-in
/// scalar `NESType`s and the derived `OptionalType(T)` lifting rule.
void describeDefaultValueDeserializerTypeTraits(PluginDescriptor& descriptor);

/// Idempotent lazy fallback for standalone tests that construct formatters without calling
/// `PluginLoader::loadBuiltinPlugins()`.
void ensureDefaultValueDeserializerTypeTraitsRegistered();

}
