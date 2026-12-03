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
#include <memory>
#include <optional>
#include <shared_mutex>
#include <type_traits>
#include <typeindex>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Types/NESType.hpp>
#include <Util/Any.hpp>

namespace NES
{

/// Process-wide catalog of registered `NamedNESParametrizedTypeClass`es, `NamedNESTypeConstructor`s,
/// and open external `TypeTrait` implementations / derived rules.
/// Populated by `PluginLoader::registerPlugins` when built-in or dynamically loaded plugins register.
/// External `TypeTrait`s let downstream components and plugins attach capabilities (e.g. physical lowering,
/// Nautilus memory layout, input/output format codecs, binder target adapters) to existing `NESType`s
/// without modifying the defining component or introducing circular build dependencies.
class NESTypeCatalog
{
public:
    using ExternalTypeTraitRuleFn = std::function<std::optional<ExplicitAny>(const NESType&)>;

private:
    struct ExternalTraitEntry
    {
        NESType targetType;
        ExplicitAny traitValue;
    };

    struct ExternalTraitRuleEntry
    {
        QualifiedIdentifier ruleName;
        ExternalTypeTraitRuleFn resolver;
    };

    mutable std::shared_mutex mutex;
    std::unordered_map<QualifiedIdentifier, NamedNESParametrizedTypeClass> typeClasses;
    std::unordered_map<QualifiedIdentifier, std::unordered_map<QualifiedIdentifier, NamedNESTypeConstructor>> typeConstructorsByRegistry;
    std::unordered_map<QualifiedIdentifier, NamedNESTypeConstructor> sqlExposedTypeConstructors;

    /// Pointer-stable storage for external traits (exact-type instances and memoized derived rule results).
    /// Entries evicted on cache invalidation or unregister are moved to `retiredTraitEntries` so returned
    /// `const TypeTrait*` pointers remain valid for the process lifetime.
    std::unordered_map<std::type_index, std::vector<std::unique_ptr<ExternalTraitEntry>>> externalTraitsByTypeIndex;
    std::unordered_map<std::type_index, std::vector<ExternalTraitRuleEntry>> externalTraitRulesByTypeIndex;
    mutable std::unordered_map<std::type_index, std::vector<std::unique_ptr<ExternalTraitEntry>>> derivedTraitCacheByTypeIndex;
    mutable std::vector<std::unique_ptr<ExternalTraitEntry>> retiredTraitEntries;

    NESTypeCatalog() = default;

    void invalidateDerivedCacheLocked(std::type_index traitType);

public:
    NESTypeCatalog(const NESTypeCatalog&) = delete;
    NESTypeCatalog& operator=(const NESTypeCatalog&) = delete;
    NESTypeCatalog(NESTypeCatalog&&) = delete;
    NESTypeCatalog& operator=(NESTypeCatalog&&) = delete;
    ~NESTypeCatalog() = default;

    /// Out-of-line singleton so shared-library plugins share a single process-wide catalog.
    static NESTypeCatalog& instance();

    /// Registers a parameterized type class. Returns false if a different type class is already registered under the same name.
    [[nodiscard]] bool registerTypeClass(const NamedNESParametrizedTypeClass& typeClass);

    /// Registers a type constructor under `registryName` (and into the collision-free SQL scope if `exposeToSqlScope` is true).
    [[nodiscard]] bool
    registerTypeConstructor(const QualifiedIdentifier& registryName, const NamedNESTypeConstructor& typeConstructor, bool exposeToSqlScope);

    /// Attaches an external `TypeTrait` implementation to an exact `NESType`.
    /// Returns false if a trait of the same `traitType` is already attached to `targetType` and `allowOverride` is false.
    [[nodiscard]] bool registerExternalTypeTrait(
        const NESType& targetType, std::type_index traitType, ExplicitAny traitValue, bool allowOverride = false);

    template <typename TypeTrait>
    [[nodiscard]] bool registerExternalTypeTrait(const NESType& targetType, TypeTrait trait, bool allowOverride = false)
    {
        using CleanTrait = std::remove_cvref_t<TypeTrait>;
        return registerExternalTypeTrait(
            targetType, std::type_index{typeid(CleanTrait)}, ExplicitAny::create(CleanTrait{std::move(trait)}), allowOverride);
    }

    /// Registers a derived/conditional rule that synthesizes `traitType` for matching `NESType`s
    /// (for example, lifting a physical/formatter trait from `T` to `OptionalType(T)`, or deriving
    /// `RelationalStreamTypeTrait` for every type with `SourceTypeTrait`).
    /// Returns false if a rule with the same `(traitType, ruleName)` is already registered.
    [[nodiscard]] bool registerExternalTypeTraitRule(
        QualifiedIdentifier ruleName, std::type_index traitType, ExternalTypeTraitRuleFn resolver);

    template <typename TypeTrait, typename ResolverFn>
    [[nodiscard]] bool registerExternalTypeTraitRule(QualifiedIdentifier ruleName, ResolverFn&& resolver)
    {
        using CleanTrait = std::remove_cvref_t<TypeTrait>;
        return registerExternalTypeTraitRule(
            std::move(ruleName),
            std::type_index{typeid(CleanTrait)},
            [fn = std::forward<ResolverFn>(resolver)](const NESType& type) -> std::optional<ExplicitAny>
            {
                if (auto resolved = fn(type); resolved.has_value())
                {
                    return ExplicitAny::create(CleanTrait{std::move(*resolved)});
                }
                return std::nullopt;
            });
    }

    /// Resolves an external `TypeTrait` (exact match first, then derived rules) for `type`.
    /// Returned pointer is pointer-stable for the process lifetime.
    [[nodiscard]] const ExplicitAny* tryFindExternalTypeTrait(const NESType& type, std::type_index traitType) const noexcept;

    /// Removes a dynamically/test-registered external trait or derived rule.
    bool unregisterExternalTypeTrait(const NESType& targetType, std::type_index traitType);

    template <typename TypeTrait>
    bool unregisterExternalTypeTrait(const NESType& targetType)
    {
        return unregisterExternalTypeTrait(targetType, std::type_index{typeid(std::remove_cvref_t<TypeTrait>)});
    }

    bool unregisterExternalTypeTraitRule(const QualifiedIdentifier& ruleName, std::type_index traitType);

    template <typename TypeTrait>
    bool unregisterExternalTypeTraitRule(const QualifiedIdentifier& ruleName)
    {
        return unregisterExternalTypeTraitRule(ruleName, std::type_index{typeid(std::remove_cvref_t<TypeTrait>)});
    }

    /// Removes a dynamically/test-registered type constructor by name (useful in unit tests).
    bool unregisterSqlTypeConstructor(const QualifiedIdentifier& typeConstructorName);
    bool unregisterTypeConstructor(const QualifiedIdentifier& registryName, const QualifiedIdentifier& typeConstructorName);
    bool unregisterTypeClass(const QualifiedIdentifier& typeClassName);

    [[nodiscard]] std::optional<NamedNESParametrizedTypeClass> findTypeClass(const QualifiedIdentifier& name) const;
    [[nodiscard]] std::vector<NamedNESParametrizedTypeClass> getAllTypeClasses() const;

    [[nodiscard]] std::optional<NamedNESTypeConstructor>
    findTypeConstructorInRegistry(const QualifiedIdentifier& registryName, const QualifiedIdentifier& typeConstructorName) const;
    [[nodiscard]] std::vector<NamedNESTypeConstructor> getTypeConstructorsInRegistry(const QualifiedIdentifier& registryName) const;

    [[nodiscard]] std::optional<NamedNESTypeConstructor> findSqlTypeConstructor(const QualifiedIdentifier& typeConstructorName) const;
    [[nodiscard]] std::vector<NamedNESTypeConstructor> getAllSqlTypeConstructors() const;
    [[nodiscard]] Schema<NamedNESTypeConstructor, Unordered> getSqlTypeConstructorSchema() const;
};

}
