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

#include <Plugins/PluginLoader.hpp>

#include <cstdint>
#include <filesystem>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include <dlfcn.h>

#include <Plugins/PluginDescriptor.hpp>
#include <Plugins/RegistryCatalog.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
using PluginAbiVersionFn = uint32_t (*)();
using PluginDynamicDescribeFn = void (*)(PluginDescriptor*);

struct LoadedDynamicLibraryRegistry
{
    std::mutex mutex;
    /// Retain handles for process lifetime so plugin vtables/code stay mapped.
    std::unordered_map<std::string, void*> loadedByCanonicalPath;

    static LoadedDynamicLibraryRegistry& instance()
    {
        static LoadedDynamicLibraryRegistry inst;
        return inst;
    }
};

void announceRegistries(const PluginDescriptor& descriptor)
{
    for (const auto& provision : descriptor.registries)
    {
        if (const auto existing = RegistryCatalog::instance().find(provision.registryName))
        {
            if (existing->singletonIdentity == provision.singletonIdentity)
            {
                continue;
            }
            throw CannotLoadPlugin(
                "{} provides registry {}, but a different registry is already announced under that name",
                descriptor.name,
                provision.registryName);
        }
        if (!RegistryCatalog::instance().addEntry(provision.registryName, provision))
        {
            throw CannotLoadPlugin("{} failed to announce registry {}", descriptor.name, provision.registryName);
        }
        for (const auto& typeClass : provision.typeClasses)
        {
            if (!NESTypeCatalog::instance().registerTypeClass(typeClass))
            {
                throw CannotLoadPlugin(
                    "{}: duplicate conflicting type class '{}' announced by registry {}",
                    descriptor.name,
                    typeClass.getFullyQualifiedName(),
                    provision.registryName);
            }
        }
    }
}

void registerEntries(const PluginDescriptor& descriptor)
{
    for (const auto& entry : descriptor.entries)
    {
        const auto provision = RegistryCatalog::instance().find(entry.registryName);
        if (!provision)
        {
            if (entry.optional)
            {
                NES_DEBUG(
                    "Skipping optional entry \"{}\": registry {} is not available in this host ({})",
                    entry.correspondingTypeConstructor.getFullyQualifiedName(),
                    entry.registryName,
                    descriptor.name);
                continue;
            }
            throw CannotLoadPlugin(
                "{} requires registry {} for entry \"{}\", but it is not available in this host",
                descriptor.name,
                entry.registryName,
                entry.correspondingTypeConstructor.getFullyQualifiedName());
        }
        switch (provision->insertEntry(entry.correspondingTypeConstructor))
        {
            case InsertResult::Success:
                break;
            case InsertResult::DuplicateKey:
                throw CannotLoadPlugin(
                    "{}: duplicate registration for \"{}\" in {}",
                    descriptor.name,
                    entry.correspondingTypeConstructor.getFullyQualifiedName(),
                    entry.registryName);
            case InsertResult::EntryTypeMismatch:
                throw CannotLoadPlugin(
                    "{}: entry \"{}\" does not match the entry type of {}",
                    descriptor.name,
                    entry.correspondingTypeConstructor.getFullyQualifiedName(),
                    entry.registryName);
        }
        if (!NESTypeCatalog::instance().registerTypeConstructor(
                entry.registryName, entry.correspondingTypeConstructor, provision->exposeToSqlScope))
        {
            throw CannotLoadPlugin(
                "{}: duplicate type constructor registration for \"{}\" (registry {}, SQL-exposed: {})",
                descriptor.name,
                entry.correspondingTypeConstructor.getFullyQualifiedName(),
                entry.registryName,
                provision->exposeToSqlScope);
        }
    }
}

void registerExternalTraits(const PluginDescriptor& descriptor)
{
    for (const auto& traitProvision : descriptor.externalTraits)
    {
        if (!NESTypeCatalog::instance().registerExternalTypeTrait(
                traitProvision.targetType, traitProvision.traitType, traitProvision.traitValue, traitProvision.allowOverride))
        {
            throw CannotLoadPlugin(
                "{}: duplicate external TypeTrait '{}' registration for target NESType",
                descriptor.name,
                traitProvision.traitType.name());
        }
    }
    for (const auto& ruleProvision : descriptor.externalTraitRules)
    {
        if (!NESTypeCatalog::instance().registerExternalTypeTraitRule(
                ruleProvision.ruleName, ruleProvision.traitType, ruleProvision.resolver))
        {
            throw CannotLoadPlugin(
                "{}: duplicate external TypeTrait rule '{}' for trait '{}'",
                descriptor.name,
                ruleProvision.ruleName,
                ruleProvision.traitType.name());
        }
    }
}
}

void PluginLoader::registerPlugins(const std::vector<PluginDescriptor>& descriptors)
{
    /// Pass 1: All registries before any entries, so entries can target registries provided by other
    /// plugins independent of order.
    for (const auto& descriptor : descriptors)
    {
        announceRegistries(descriptor);
    }
    /// Pass 2: All entries and their type constructors.
    for (const auto& descriptor : descriptors)
    {
        registerEntries(descriptor);
    }
    /// Pass 3: All external TypeTrait instances and derived rules.
    for (const auto& descriptor : descriptors)
    {
        registerExternalTraits(descriptor);
    }
}

void PluginLoader::loadDynamicPlugin(const std::filesystem::path& libraryPath)
{
    loadDynamicPlugins({libraryPath});
}

void PluginLoader::loadDynamicPlugins(const std::vector<std::filesystem::path>& libraryPaths)
{
    std::vector<PluginDescriptor> descriptors;
    descriptors.reserve(libraryPaths.size());

    auto& loadedRegistry = LoadedDynamicLibraryRegistry::instance();
    for (const auto& rawPath : libraryPaths)
    {
        std::error_code ec;
        const auto canonicalPath = std::filesystem::weakly_canonical(rawPath, ec);
        const std::string pathKey = ec ? rawPath.string() : canonicalPath.string();

        {
            std::scoped_lock lock{loadedRegistry.mutex};
            if (loadedRegistry.loadedByCanonicalPath.contains(pathKey))
            {
                NES_DEBUG("Dynamic plugin '{}' is already loaded; skipping", pathKey);
                continue;
            }
        }

        /// RTLD_GLOBAL is required so C++ RTTI / vague-linkage typeinfo symbols (used by std::type_index
        /// and dynamic_cast in NESType / ExplicitAny / TypeTrait lookups) unify across shared libraries.
        void* handle = dlopen(pathKey.c_str(), RTLD_NOW | RTLD_GLOBAL);
        if (handle == nullptr)
        {
            const char* err = dlerror();
            throw CannotLoadPlugin(
                "Failed to dlopen dynamic plugin '{}': {}", pathKey, err != nullptr ? err : "unknown dlerror");
        }

        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        const auto abiVersionFn = reinterpret_cast<PluginAbiVersionFn>(dlsym(handle, "nes_plugin_abi_version"));
        if (abiVersionFn == nullptr)
        {
            dlclose(handle);
            throw CannotLoadPlugin("Dynamic plugin '{}' is missing required symbol 'nes_plugin_abi_version'", pathKey);
        }
        const uint32_t pluginAbiVersion = abiVersionFn();
        if (pluginAbiVersion != NES_PLUGIN_ABI_VERSION)
        {
            dlclose(handle);
            throw CannotLoadPlugin(
                "Dynamic plugin '{}' ABI version mismatch: expected {}, got {}",
                pathKey,
                NES_PLUGIN_ABI_VERSION,
                pluginAbiVersion);
        }

        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        const auto describeFn = reinterpret_cast<PluginDynamicDescribeFn>(dlsym(handle, "nes_describe_plugin"));
        if (describeFn == nullptr)
        {
            dlclose(handle);
            throw CannotLoadPlugin("Dynamic plugin '{}' is missing required symbol 'nes_describe_plugin'", pathKey);
        }

        PluginDescriptor descriptor;
        descriptor.name = pathKey;
        describeFn(&descriptor);

        {
            std::scoped_lock lock{loadedRegistry.mutex};
            loadedRegistry.loadedByCanonicalPath.emplace(pathKey, handle);
        }
        descriptors.push_back(std::move(descriptor));
    }

    if (!descriptors.empty())
    {
        registerPlugins(descriptors);
    }
}

}
