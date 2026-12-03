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
#include <Functions/FunctionProvider.hpp>

#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/ScalarTypes.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/ConstantLoweringTypeTrait.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Schema/Binder.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Types/NESType.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES::QueryCompilation
{
PhysicalFunction FunctionProvider::lowerFunction(LogicalFunction logicalFunction, const FieldMappingTrait& fieldMappingTrait)
{
    /// 1. Recursively lower the children of the function node.
    std::vector<PhysicalFunction> childFunctions;
    std::vector<DataType> inputTypes;
    std::vector<NESType> inputNESTypes;
    for (const auto& child : logicalFunction.getChildren())
    {
        childFunctions.emplace_back(lowerFunction(child, fieldMappingTrait));
        const auto childDataType = child.getDataType();
        inputTypes.emplace_back(childDataType);
        inputNESTypes.emplace_back(childDataType.toNESType());
    }

    /// 2. The field access and constant value nodes are special as they require a different treatment,
    /// due to them not simply getting a childFunction as a parameter.
    if (const auto fieldAccessFunction = logicalFunction.tryGetAs<FieldAccessLogicalFunction>())
    {
        const auto mappedName = fieldMappingTrait.getMapping(unbind(fieldAccessFunction.value()->getField()));
        INVARIANT(mappedName.has_value(), "Can not find mapping for {}", fieldAccessFunction.value()->getField());
        return FieldAccessPhysicalFunction(mappedName.value());
    }
    if (const auto constantValueFunction = logicalFunction.tryGetAs<ConstantValueLogicalFunction>())
    {
        return lowerConstantFunction(constantValueFunction->get());
    }

    /// 3. Calling the registry to create an executable function.
    if (const auto factory = PhysicalFunctionRegistry::instance().find(std::string(logicalFunction.getType())))
    {
        const auto outputType = logicalFunction.getDataType();
        return (*factory)(PhysicalFunctionRegistryArguments{
            .childFunctions = std::move(childFunctions),
            .inputTypes = std::move(inputTypes),
            .outputType = outputType,
            .inputNESTypes = std::move(inputNESTypes),
            .outputNESType = outputType.toNESType()});
    }
    throw UnknownFunctionType("Can not lower function: {}", logicalFunction);
}

PhysicalFunction FunctionProvider::lowerConstantFunction(const ConstantValueLogicalFunction& constantFunction)
{
    ensureConstantLoweringTypeTraitsRegistered();
    const auto& nesVal = constantFunction.getValue();
    const auto& nesType = nesVal.getType();
    if (const auto* trait = nesType.tryGetTypeTrait<ConstantLoweringTypeTrait>(); trait != nullptr && trait->lowerConstant)
    {
        return trait->lowerConstant(nesVal, isOptionalNESType(nesType), constantFunction.isNullValue());
    }
    throw UnknownPhysicalType("the {} type is not supported for constant lowering", nesType);
}
}
