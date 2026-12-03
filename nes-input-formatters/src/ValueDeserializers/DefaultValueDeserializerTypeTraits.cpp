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

#include <ValueDeserializerTypeTraits.hpp>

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

std::optional<DefaultValueDeserializerTypeTrait> deriveOptionalDefaultValueDeserializerTrait(const NESType& type)
{
    const auto* optionalType = type.tryGetAs<OptionalType>();
    if (optionalType == nullptr)
    {
        return std::nullopt;
    }
    if (const auto* innerTrait = optionalType->getInnerType().tryGetTypeTrait<DefaultValueDeserializerTypeTrait>())
    {
        return *innerTrait;
    }
    return std::nullopt;
}

}

void describeDefaultValueDeserializerTypeTraits(PluginDescriptor& descriptor)
{
    auto add = [&](const NESType& type, std::string key)
    {
        descriptor.externalTraits.push_back(provideExternalTypeTrait<DefaultValueDeserializerTypeTrait>(
            type, DefaultValueDeserializerTypeTrait{.deserializerKey = std::move(key)}));
    };

    add(UInt8Type::makeNESType(), "DefaultUINT8");
    add(UInt16Type::makeNESType(), "DefaultUINT16");
    add(UInt32Type::makeNESType(), "DefaultUINT32");
    add(UInt64Type::makeNESType(), "DefaultUINT64");
    add(Int8Type::makeNESType(), "DefaultINT8");
    add(Int16Type::makeNESType(), "DefaultINT16");
    add(Int32Type::makeNESType(), "DefaultINT32");
    add(Int64Type::makeNESType(), "DefaultINT64");
    add(Float32Type::makeNESType(), "DefaultF32");
    add(Float64Type::makeNESType(), "DefaultF64");
    add(BooleanType::makeNESType(), "DefaultBOOL");
    add(CharType::makeNESType(), "DefaultCHAR");
    add(VarSizedType::makeNESType(), "DefaultVARSIZED");

    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<DefaultValueDeserializerTypeTrait>(
        QualifiedIdentifier::parse("NES.OptionalDefaultValueDeserializer"), &deriveOptionalDefaultValueDeserializerTrait));
}

void ensureDefaultValueDeserializerTypeTraitsRegistered()
{
    if (Int32Type::makeNESType().hasTypeTrait<DefaultValueDeserializerTypeTrait>())
    {
        return;
    }
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            if (Int32Type::makeNESType().hasTypeTrait<DefaultValueDeserializerTypeTrait>())
            {
                return;
            }
            PluginDescriptor descriptor;
            descriptor.name = "nes-input-formatters-lazy-deserializer-traits";
            describeDefaultValueDeserializerTypeTraits(descriptor);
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
