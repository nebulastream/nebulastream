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

#include <filesystem>
#include <vector>
#include <Plugins/PluginDescriptor.hpp>

namespace NES
{

/// Implements the actual registration of registries, entries, and external TypeTraits into
/// RegistryCatalog and NESTypeCatalog, and supports loading dynamic shared-library plugins.
class PluginLoader
{
public:
    /// Registers everything the given plugins provide, in three passes:
    /// 1. All registries (and their type classes) are announced in RegistryCatalog / NESTypeCatalog.
    /// 2. All entries (and their type constructors) are inserted into their target registries.
    /// 3. All external TypeTrait instances and derived TypeTrait rules are attached in NESTypeCatalog.
    /// Re-providing the same registry singleton under the same name is an idempotent no-op.
    /// Throws CannotLoadPlugin on registry name collisions, duplicate entry keys, entry-type mismatches,
    /// duplicate external trait registrations, or required entries whose registry is unknown.
    /// There is no rollback: entries registered before a failure remain, so treat a failed call as fatal.
    static void registerPlugins(const std::vector<PluginDescriptor>& descriptors);

    /// Dynamically loads a shared-library plugin (.so) via dlopen(RTLD_NOW | RTLD_GLOBAL),
    /// validates `nes_plugin_abi_version()`, invokes `nes_describe_plugin`, and registers its
    /// descriptor via `registerPlugins`. Loading an already-loaded canonical path is an idempotent no-op.
    static void loadDynamicPlugin(const std::filesystem::path& libraryPath);

    /// Dynamically loads a batch of shared-library plugins together so their registries, entries,
    /// and external traits are registered in order-independent three-pass fashion.
    static void loadDynamicPlugins(const std::vector<std::filesystem::path>& libraryPaths);
};

}
