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

#include <JSONValueDeserializerTypeTraits.hpp>

#include <mutex>
#include <optional>
#include <string>

#include <DataTypes/ScalarTypes.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>

namespace NES
{
namespace
{

std::optional<JSONValueDeserializerTypeTrait> deriveOptionalJSONValueDeserializerTrait(const NESType& type)
{
    const auto* optionalType = type.tryGetAs<OptionalType>();
    if (optionalType == nullptr)
    {
        return std::nullopt;
    }
    if (const auto* innerTrait = optionalType->getInnerType().tryGetTypeTrait<JSONValueDeserializerTypeTrait>())
    {
        return *innerTrait;
    }
    return std::nullopt;
}

}

void describeJSONValueDeserializerTypeTraits(PluginDescriptor& descriptor)
{
    /// The raw JSON text of a string/char still carries JSON escape sequences; use the JSON-aware deserializers.
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueDeserializerTypeTrait>(
        CharType::makeNESType(), JSONValueDeserializerTypeTrait{.deserializerKey = "JSONCHAR"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueDeserializerTypeTrait>(
        VarSizedType::makeNESType(), JSONValueDeserializerTypeTrait{.deserializerKey = "JSONVARSIZED"}));

    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<JSONValueDeserializerTypeTrait>(
        QualifiedIdentifier::parse("NES.OptionalJSONValueDeserializer"), &deriveOptionalJSONValueDeserializerTrait));
}

void ensureJSONValueDeserializerTypeTraitsRegistered()
{
    if (VarSizedType::makeNESType().hasTypeTrait<JSONValueDeserializerTypeTrait>())
    {
        return;
    }
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            if (VarSizedType::makeNESType().hasTypeTrait<JSONValueDeserializerTypeTrait>())
            {
                return;
            }
            PluginDescriptor descriptor;
            descriptor.name = "json-input-formatter-lazy-deserializer-traits";
            describeJSONValueDeserializerTypeTraits(descriptor);
            auto& catalog = NESTypeCatalog::instance();
            for (const auto& traitProvision : descriptor.externalTraits)
            {
                (void)catalog.registerExternalTypeTrait(
                    traitProvision.targetType, traitProvision.traitType, traitProvision.traitValue, traitProvision.allowOverride);
            }
            for (const auto& ruleProvision : descriptor.externalTraitRules)
            {
                (void)catalog.registerExternalTypeTraitRule(ruleProvision.ruleName, ruleProvision.traitType, ruleProvision.resolver);
            }
        });
}

}
