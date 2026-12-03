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

#include <JSONValueSerializerTypeTraits.hpp>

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

std::optional<JSONValueSerializerTypeTrait> deriveOptionalJSONValueSerializerTrait(const NESType& type)
{
    const auto* optionalType = type.tryGetAs<OptionalType>();
    if (optionalType == nullptr)
    {
        return std::nullopt;
    }
    if (const auto* innerTrait = optionalType->getInnerType().tryGetTypeTrait<JSONValueSerializerTypeTrait>())
    {
        return *innerTrait;
    }
    return std::nullopt;
}

}

void describeJSONValueSerializerTypeTraits(PluginDescriptor& descriptor)
{
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueSerializerTypeTrait>(
        Float32Type::makeNESType(), JSONValueSerializerTypeTrait{.serializerKey = "JSONF32"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueSerializerTypeTrait>(
        Float64Type::makeNESType(), JSONValueSerializerTypeTrait{.serializerKey = "JSONF64"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueSerializerTypeTrait>(
        CharType::makeNESType(), JSONValueSerializerTypeTrait{.serializerKey = "JSONCHAR"}));
    descriptor.externalTraits.push_back(provideExternalTypeTrait<JSONValueSerializerTypeTrait>(
        VarSizedType::makeNESType(), JSONValueSerializerTypeTrait{.serializerKey = "JSONVARSIZED"}));

    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<JSONValueSerializerTypeTrait>(
        QualifiedIdentifier::parse("NES.OptionalJSONValueSerializer"), &deriveOptionalJSONValueSerializerTrait));
}

void ensureJSONValueSerializerTypeTraitsRegistered()
{
    if (VarSizedType::makeNESType().hasTypeTrait<JSONValueSerializerTypeTrait>())
    {
        return;
    }
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            if (VarSizedType::makeNESType().hasTypeTrait<JSONValueSerializerTypeTrait>())
            {
                return;
            }
            PluginDescriptor descriptor;
            descriptor.name = "json-output-formatter-lazy-serializer-traits";
            describeJSONValueSerializerTypeTraits(descriptor);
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
