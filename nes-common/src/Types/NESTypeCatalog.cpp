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

#include <Types/NESTypeCatalog.hpp>

#include <algorithm>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <ranges>
#include <shared_mutex>
#include <typeindex>
#include <utility>
#include <vector>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Types/NESType.hpp>
#include <Util/Any.hpp>

namespace NES
{

namespace
{
constexpr size_t MAX_DERIVED_TRAIT_RECURSION_DEPTH = 32;
thread_local size_t derivedTraitRecursionDepth = 0;

struct RecursionDepthGuard
{
    RecursionDepthGuard() noexcept { ++derivedTraitRecursionDepth; }
    ~RecursionDepthGuard() noexcept { --derivedTraitRecursionDepth; }
    RecursionDepthGuard(const RecursionDepthGuard&) = delete;
    RecursionDepthGuard& operator=(const RecursionDepthGuard&) = delete;
};
}

namespace detail
{
const ExplicitAny* tryFindExternalTypeTrait(const NESType& type, const std::type_index traitType) noexcept
{
    return NESTypeCatalog::instance().tryFindExternalTypeTrait(type, traitType);
}
}

NESTypeCatalog& NESTypeCatalog::instance()
{
    static NESTypeCatalog inst;
    return inst;
}

void NESTypeCatalog::invalidateDerivedCacheLocked(const std::type_index traitType)
{
    if (const auto cacheIt = derivedTraitCacheByTypeIndex.find(traitType); cacheIt != derivedTraitCacheByTypeIndex.end())
    {
        for (auto& entry : cacheIt->second)
        {
            retiredTraitEntries.push_back(std::move(entry));
        }
        cacheIt->second.clear();
    }
}

bool NESTypeCatalog::registerTypeClass(const NamedNESParametrizedTypeClass& typeClass)
{
    std::unique_lock lock{mutex};
    const auto& key = typeClass.getFullyQualifiedName();
    if (const auto it = typeClasses.find(key); it != typeClasses.end())
    {
        return it->second == typeClass;
    }
    typeClasses.emplace(key, typeClass);
    return true;
}

bool NESTypeCatalog::registerTypeConstructor(
    const QualifiedIdentifier& registryName, const NamedNESTypeConstructor& typeConstructor, const bool exposeToSqlScope)
{
    std::unique_lock lock{mutex};
    const auto& typeConstructorName = typeConstructor.getFullyQualifiedName();
    if (exposeToSqlScope && sqlExposedTypeConstructors.contains(typeConstructorName))
    {
        return false;
    }

    auto& regMap = typeConstructorsByRegistry[registryName];
    if (!regMap.try_emplace(typeConstructorName, typeConstructor).second)
    {
        return false;
    }

    if (exposeToSqlScope)
    {
        sqlExposedTypeConstructors.emplace(typeConstructorName, typeConstructor);
    }
    return true;
}

bool NESTypeCatalog::registerExternalTypeTrait(
    const NESType& targetType, const std::type_index traitType, ExplicitAny traitValue, const bool allowOverride)
{
    std::unique_lock lock{mutex};
    auto& entries = externalTraitsByTypeIndex[traitType];
    for (auto& entry : entries)
    {
        if (entry->targetType == targetType)
        {
            if (!allowOverride)
            {
                return false;
            }
            retiredTraitEntries.push_back(std::move(entry));
            entry = std::make_unique<ExternalTraitEntry>(ExternalTraitEntry{.targetType = targetType, .traitValue = std::move(traitValue)});
            invalidateDerivedCacheLocked(traitType);
            return true;
        }
    }
    entries.push_back(
        std::make_unique<ExternalTraitEntry>(ExternalTraitEntry{.targetType = targetType, .traitValue = std::move(traitValue)}));
    invalidateDerivedCacheLocked(traitType);
    return true;
}

bool NESTypeCatalog::registerExternalTypeTraitRule(
    QualifiedIdentifier ruleName, const std::type_index traitType, ExternalTypeTraitRuleFn resolver)
{
    std::unique_lock lock{mutex};
    auto& rules = externalTraitRulesByTypeIndex[traitType];
    const auto existing = std::ranges::find_if(
        rules, [&ruleName](const ExternalTraitRuleEntry& entry) { return entry.ruleName == ruleName; });
    if (existing != rules.end())
    {
        return false;
    }
    rules.push_back(ExternalTraitRuleEntry{.ruleName = std::move(ruleName), .resolver = std::move(resolver)});
    invalidateDerivedCacheLocked(traitType);
    return true;
}

const ExplicitAny* NESTypeCatalog::tryFindExternalTypeTrait(const NESType& type, const std::type_index traitType) const noexcept
{
    try
    {
        std::vector<ExternalTypeTraitRuleFn> candidateRules;
        {
            std::shared_lock lock{mutex};
            if (const auto exactIt = externalTraitsByTypeIndex.find(traitType); exactIt != externalTraitsByTypeIndex.end())
            {
                for (const auto& entry : exactIt->second)
                {
                    if (entry->targetType == type)
                    {
                        return &entry->traitValue;
                    }
                }
            }
            if (const auto cacheIt = derivedTraitCacheByTypeIndex.find(traitType); cacheIt != derivedTraitCacheByTypeIndex.end())
            {
                for (const auto& entry : cacheIt->second)
                {
                    if (entry->targetType == type)
                    {
                        return &entry->traitValue;
                    }
                }
            }
            if (const auto rulesIt = externalTraitRulesByTypeIndex.find(traitType);
                rulesIt != externalTraitRulesByTypeIndex.end() && !rulesIt->second.empty())
            {
                candidateRules.reserve(rulesIt->second.size());
                for (const auto& rule : rulesIt->second)
                {
                    candidateRules.push_back(rule.resolver);
                }
            }
        }

        if (candidateRules.empty() || derivedTraitRecursionDepth >= MAX_DERIVED_TRAIT_RECURSION_DEPTH)
        {
            return nullptr;
        }

        const RecursionDepthGuard depthGuard{};
        for (const auto& rule : candidateRules)
        {
            if (auto resolved = rule(type); resolved.has_value())
            {
                std::unique_lock lock{mutex};
                auto& cache = derivedTraitCacheByTypeIndex[traitType];
                for (const auto& existing : cache)
                {
                    if (existing->targetType == type)
                    {
                        return &existing->traitValue;
                    }
                }
                cache.push_back(
                    std::make_unique<ExternalTraitEntry>(ExternalTraitEntry{.targetType = type, .traitValue = std::move(*resolved)}));
                return &cache.back()->traitValue;
            }
        }
        return nullptr;
    }
    catch (...)
    {
        return nullptr;
    }
}

bool NESTypeCatalog::unregisterExternalTypeTrait(const NESType& targetType, const std::type_index traitType)
{
    std::unique_lock lock{mutex};
    const auto it = externalTraitsByTypeIndex.find(traitType);
    if (it == externalTraitsByTypeIndex.end())
    {
        return false;
    }
    auto& entries = it->second;
    for (auto entryIt = entries.begin(); entryIt != entries.end(); ++entryIt)
    {
        if ((*entryIt)->targetType == targetType)
        {
            retiredTraitEntries.push_back(std::move(*entryIt));
            entries.erase(entryIt);
            invalidateDerivedCacheLocked(traitType);
            return true;
        }
    }
    return false;
}

bool NESTypeCatalog::unregisterExternalTypeTraitRule(const QualifiedIdentifier& ruleName, const std::type_index traitType)
{
    std::unique_lock lock{mutex};
    const auto it = externalTraitRulesByTypeIndex.find(traitType);
    if (it == externalTraitRulesByTypeIndex.end())
    {
        return false;
    }
    auto& rules = it->second;
    const auto erased = std::erase_if(rules, [&ruleName](const ExternalTraitRuleEntry& entry) { return entry.ruleName == ruleName; });
    if (erased > 0)
    {
        invalidateDerivedCacheLocked(traitType);
        return true;
    }
    return false;
}

bool NESTypeCatalog::unregisterSqlTypeConstructor(const QualifiedIdentifier& typeConstructorName)
{
    std::unique_lock lock{mutex};
    return sqlExposedTypeConstructors.erase(typeConstructorName) > 0;
}

bool NESTypeCatalog::unregisterTypeConstructor(const QualifiedIdentifier& registryName, const QualifiedIdentifier& typeConstructorName)
{
    std::unique_lock lock{mutex};
    sqlExposedTypeConstructors.erase(typeConstructorName);
    if (const auto regIt = typeConstructorsByRegistry.find(registryName); regIt != typeConstructorsByRegistry.end())
    {
        return regIt->second.erase(typeConstructorName) > 0;
    }
    return false;
}

bool NESTypeCatalog::unregisterTypeClass(const QualifiedIdentifier& typeClassName)
{
    std::unique_lock lock{mutex};
    return typeClasses.erase(typeClassName) > 0;
}

std::optional<NamedNESParametrizedTypeClass> NESTypeCatalog::findTypeClass(const QualifiedIdentifier& name) const
{
    std::shared_lock lock{mutex};
    if (const auto it = typeClasses.find(name); it != typeClasses.end())
    {
        return it->second;
    }
    return std::nullopt;
}

std::vector<NamedNESParametrizedTypeClass> NESTypeCatalog::getAllTypeClasses() const
{
    std::shared_lock lock{mutex};
    return typeClasses | std::views::values | std::ranges::to<std::vector>();
}

std::optional<NamedNESTypeConstructor>
NESTypeCatalog::findTypeConstructorInRegistry(const QualifiedIdentifier& registryName, const QualifiedIdentifier& typeConstructorName) const
{
    std::shared_lock lock{mutex};
    if (const auto regIt = typeConstructorsByRegistry.find(registryName); regIt != typeConstructorsByRegistry.end())
    {
        if (const auto fnIt = regIt->second.find(typeConstructorName); fnIt != regIt->second.end())
        {
            return fnIt->second;
        }
    }
    return std::nullopt;
}

std::vector<NamedNESTypeConstructor> NESTypeCatalog::getTypeConstructorsInRegistry(const QualifiedIdentifier& registryName) const
{
    std::shared_lock lock{mutex};
    if (const auto regIt = typeConstructorsByRegistry.find(registryName); regIt != typeConstructorsByRegistry.end())
    {
        return regIt->second | std::views::values | std::ranges::to<std::vector>();
    }
    return {};
}

std::optional<NamedNESTypeConstructor> NESTypeCatalog::findSqlTypeConstructor(const QualifiedIdentifier& typeConstructorName) const
{
    std::shared_lock lock{mutex};
    if (const auto it = sqlExposedTypeConstructors.find(typeConstructorName); it != sqlExposedTypeConstructors.end())
    {
        return it->second;
    }
    return std::nullopt;
}

std::vector<NamedNESTypeConstructor> NESTypeCatalog::getAllSqlTypeConstructors() const
{
    std::shared_lock lock{mutex};
    return sqlExposedTypeConstructors | std::views::values | std::ranges::to<std::vector>();
}

Schema<NamedNESTypeConstructor, Unordered> NESTypeCatalog::getSqlTypeConstructorSchema() const
{
    std::shared_lock lock{mutex};
    return sqlExposedTypeConstructors | std::views::values | std::ranges::to<Schema<NamedNESTypeConstructor, Unordered>>();
}

}
