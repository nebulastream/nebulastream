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

#include <DataTypes/NautilusPhysicalTypeTrait.hpp>

#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <utility>

#include <DataTypes/DataTypesUtil.hpp>
#include <DataTypes/ScalarTypes.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>

namespace NES
{
namespace
{

template <typename ScalarTypeTag, bool HasMinMax>
NautilusPhysicalTypeTrait makeFixedScalarNautilusTrait()
{
    using CppType = typename ScalarTypeTag::ValueType;
    NautilusPhysicalTypeTrait trait;
    trait.inlineSizeInBytes = sizeof(CppType);
    trait.isVariableSized = false;
    trait.isNullable = false;
    trait.readFromMemory = [](const nautilus::val<int8_t*>& memRef, const bool nullable, const nautilus::val<bool>& isNull) -> VarVal
    { return VarVal{readValueFromMemRef<CppType>(memRef), nullable, isNull}; };
    trait.castFrom = [](const VarVal& value) -> VarVal
    { return VarVal{value.getRawValueAs<nautilus::val<CppType>>(), value.isNullable(), value.isNull()}; };
    if constexpr (HasMinMax)
    {
        trait.createMinValue = []() -> VarVal { return VarVal(nautilus::val<CppType>(std::numeric_limits<CppType>::min())); };
        trait.createMaxValue = []() -> VarVal { return VarVal(nautilus::val<CppType>(std::numeric_limits<CppType>::max())); };
    }
    return trait;
}

NautilusPhysicalTypeTrait makeVarSizedNautilusTrait()
{
    NautilusPhysicalTypeTrait trait;
    trait.inlineSizeInBytes = sizeof(uint64_t);
    trait.isVariableSized = true;
    trait.isNullable = false;
    trait.castFrom = [](const VarVal& value) -> VarVal
    { return VarVal{value.getRawValueAs<VariableSizedData>(), value.isNullable(), value.isNull()}; };
    return trait;
}

std::optional<NautilusPhysicalTypeTrait> deriveOptionalNautilusTrait(const NESType& type)
{
    const auto* optionalType = type.tryGetAs<OptionalType>();
    if (optionalType == nullptr)
    {
        return std::nullopt;
    }
    const auto* innerTrait = optionalType->getInnerType().tryGetTypeTrait<NautilusPhysicalTypeTrait>();
    if (innerTrait == nullptr)
    {
        return std::nullopt;
    }
    NautilusPhysicalTypeTrait lifted = *innerTrait;
    lifted.isNullable = true;
    if (innerTrait->readFromMemory)
    {
        auto innerRead = innerTrait->readFromMemory;
        lifted.readFromMemory = [innerRead = std::move(innerRead)](
                                    const nautilus::val<int8_t*>& memRef,
                                    const bool /*nullable*/,
                                    const nautilus::val<bool>& isNull) -> VarVal { return innerRead(memRef, true, isNull); };
    }
    return lifted;
}

}

void describeNautilusPhysicalTypeTraits(PluginDescriptor& descriptor)
{
    auto addFixed = [&]<typename ScalarTypeTag, bool HasMinMax>()
    {
        descriptor.externalTraits.push_back(provideExternalTypeTrait<NautilusPhysicalTypeTrait>(
            ScalarTypeTag::makeNESType(), makeFixedScalarNautilusTrait<ScalarTypeTag, HasMinMax>()));
    };

    addFixed.template operator()<BooleanType, false>();
    addFixed.template operator()<CharType, false>();
    addFixed.template operator()<Int8Type, true>();
    addFixed.template operator()<Int16Type, true>();
    addFixed.template operator()<Int32Type, true>();
    addFixed.template operator()<Int64Type, true>();
    addFixed.template operator()<UInt8Type, true>();
    addFixed.template operator()<UInt16Type, true>();
    addFixed.template operator()<UInt32Type, true>();
    addFixed.template operator()<UInt64Type, true>();
    addFixed.template operator()<Float32Type, true>();
    addFixed.template operator()<Float64Type, true>();

    descriptor.externalTraits.push_back(
        provideExternalTypeTrait<NautilusPhysicalTypeTrait>(VarSizedType::makeNESType(), makeVarSizedNautilusTrait()));

    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<NautilusPhysicalTypeTrait>(
        QualifiedIdentifier::parse("NES.OptionalNautilusPhysicalType"), &deriveOptionalNautilusTrait));
}

void ensureNautilusPhysicalTypeTraitsRegistered()
{
    if (Int32Type::makeNESType().hasTypeTrait<NautilusPhysicalTypeTrait>())
    {
        return;
    }
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            if (Int32Type::makeNESType().hasTypeTrait<NautilusPhysicalTypeTrait>())
            {
                return;
            }
            PluginDescriptor descriptor;
            descriptor.name = "nes-nautilus-lazy-traits";
            describeNautilusPhysicalTypeTraits(descriptor);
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
