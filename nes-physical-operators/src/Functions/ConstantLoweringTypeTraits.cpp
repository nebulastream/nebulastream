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

#include <Functions/ConstantLoweringTypeTrait.hpp>

#include <cstdint>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <variant>

#include <DataTypes/ScalarTypes.hpp>
#include <Functions/ConstantValuePhysicalFunction.hpp>
#include <Functions/ConstantValueVariableSizePhysicalFunction.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <ErrorHandling.hpp>
#include <nameof.hpp>

namespace NES
{
namespace
{

template <typename FnType, typename ValueType>
ConstantLoweringTypeTrait makeFixedConstantLoweringTrait()
{
    return ConstantLoweringTypeTrait{
        .lowerConstant = [](const NESValue& value, const bool nullable, const bool isNull) -> PhysicalFunction
        {
            if (isNull)
            {
                return FnType(ValueType{}, /*nullable=*/true, /*isNull=*/true);
            }
            const auto* typedPtr = value.tryGetAs<ValueType>();
            if (typedPtr == nullptr)
            {
                throw QueryCompilerError(
                    "ConstantValueLogicalFunction NESValue payload does not match expected physical type {}", NAMEOF_TYPE(ValueType));
            }
            return FnType(*typedPtr, nullable, /*isNull=*/false);
        }};
}

ConstantLoweringTypeTrait makeVarSizedConstantLoweringTrait()
{
    return ConstantLoweringTypeTrait{
        .lowerConstant = [](const NESValue& value, const bool nullable, const bool isNull) -> PhysicalFunction
        {
            if (isNull)
            {
                return ConstantValueVariableSizePhysicalFunction(nullptr, 0, /*nullable=*/true, /*isNull=*/true);
            }
            const auto* strPtr = value.tryGetAs<std::string>();
            if (strPtr == nullptr)
            {
                throw QueryCompilerError("ConstantValueLogicalFunction NESValue payload does not match VARSIZED std::string");
            }
            return ConstantValueVariableSizePhysicalFunction(
                reinterpret_cast<const int8_t*>(strPtr->c_str()), strPtr->size(), nullable, /*isNull=*/false);
        }};
}

std::optional<ConstantLoweringTypeTrait> deriveOptionalConstantLoweringTrait(const NESType& type)
{
    const auto* optionalType = type.tryGetAs<OptionalType>();
    if (optionalType == nullptr)
    {
        return std::nullopt;
    }
    const auto* innerTrait = optionalType->getInnerType().tryGetTypeTrait<ConstantLoweringTypeTrait>();
    if (innerTrait == nullptr || !innerTrait->lowerConstant)
    {
        return std::nullopt;
    }
    auto innerLower = innerTrait->lowerConstant;
    return ConstantLoweringTypeTrait{
        .lowerConstant = [innerLower = std::move(innerLower)](
                             const NESValue& value, const bool /*nullable*/, const bool isNull) -> PhysicalFunction
        {
            const bool effectiveIsNull = isNull || (value.tryGetAs<std::monostate>() != nullptr);
            return innerLower(value, /*nullable=*/true, effectiveIsNull);
        }};
}

}

void describeConstantLoweringTypeTraits(PluginDescriptor& descriptor)
{
    auto addFixed = [&]<typename ScalarTypeTag, typename FnType>()
    {
        descriptor.externalTraits.push_back(provideExternalTypeTrait<ConstantLoweringTypeTrait>(
            ScalarTypeTag::makeNESType(), makeFixedConstantLoweringTrait<FnType, typename ScalarTypeTag::ValueType>()));
    };

    addFixed.template operator()<UInt8Type, ConstantUInt8ValueFunction>();
    addFixed.template operator()<UInt16Type, ConstantUInt16ValueFunction>();
    addFixed.template operator()<UInt32Type, ConstantUInt32ValueFunction>();
    addFixed.template operator()<UInt64Type, ConstantUInt64ValueFunction>();
    addFixed.template operator()<Int8Type, ConstantInt8ValueFunction>();
    addFixed.template operator()<Int16Type, ConstantInt16ValueFunction>();
    addFixed.template operator()<Int32Type, ConstantInt32ValueFunction>();
    addFixed.template operator()<Int64Type, ConstantInt64ValueFunction>();
    addFixed.template operator()<Float32Type, ConstantFloatValueFunction>();
    addFixed.template operator()<Float64Type, ConstantDoubleValueFunction>();
    addFixed.template operator()<BooleanType, ConstantBooleanValueFunction>();
    addFixed.template operator()<CharType, ConstantCharValueFunction>();

    descriptor.externalTraits.push_back(
        provideExternalTypeTrait<ConstantLoweringTypeTrait>(VarSizedType::makeNESType(), makeVarSizedConstantLoweringTrait()));

    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<ConstantLoweringTypeTrait>(
        QualifiedIdentifier::parse("NES.OptionalConstantLowering"), &deriveOptionalConstantLoweringTrait));
}

void ensureConstantLoweringTypeTraitsRegistered()
{
    if (Int32Type::makeNESType().hasTypeTrait<ConstantLoweringTypeTrait>())
    {
        return;
    }
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            if (Int32Type::makeNESType().hasTypeTrait<ConstantLoweringTypeTrait>())
            {
                return;
            }
            PluginDescriptor descriptor;
            descriptor.name = "nes-physical-operators-lazy-constant-lowering-traits";
            describeConstantLoweringTypeTraits(descriptor);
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
