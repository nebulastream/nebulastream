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

#include <Functions/VectorFunctions/CosSimPhysicalFunction.hpp>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <string>
#include <utility>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <nautilus/control_flow.hpp>
#include <nautilus/function.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>

namespace NES
{
CosSimPhysicalFunction::CosSimPhysicalFunction(
    PhysicalFunction leftPhysicalFunction, PhysicalFunction rightPhysicalFunction, DataType outputType)
    : leftPhysicalFunction(std::move(leftPhysicalFunction))
    , rightPhysicalFunction(std::move(rightPhysicalFunction))
    , outputType(std::move(outputType))
{
}

namespace
{
/// Needed as because `reinterpret_cast` disregards possible misalignment.
double readElement(const int8_t* vector, const uint64_t index)
{
    float element = 0;
    std::memcpy(&element, vector + (index * sizeof(float)), sizeof(float));
    return element;
}

/// Takes raw pointers and byte lengths for a pair of float32 vectors.
double computeCosineSimilarity(
    const int8_t* inputPtrLeft, const uint64_t inputSizeLeft, const int8_t* inputPtrRight, const uint64_t inputSizeRight)
{
    if (inputSizeLeft % sizeof(float) != 0 || inputSizeRight % sizeof(float) != 0)
    {
        throw FormattingError(
            "COSINE_SIMILARITY inputs must have byte sizes divisible by sizeof(float) ({}), but got left: {} bytes, right: {} bytes",
            sizeof(float),
            inputSizeLeft,
            inputSizeRight);
    }

    const uint64_t dimLeft = inputSizeLeft / sizeof(float);
    const uint64_t dimRight = inputSizeRight / sizeof(float);

    double dot = 0.0;
    double normLeft = 0.0;
    double normRight = 0.0;

    for (uint64_t i = 0; i < dimLeft && i < dimRight; ++i)
    {
        const auto vectorElementLeft = readElement(inputPtrLeft, i);
        const auto vectorElementRight = readElement(inputPtrRight, i);
        dot += vectorElementLeft * vectorElementRight;
        normLeft += vectorElementLeft * vectorElementLeft;
        normRight += vectorElementRight * vectorElementRight;
    }
    /// Following steps are a padding.
    /// Elements of the shorter vector are assumed to be 0.
    for (uint64_t i = dimLeft; i < dimRight; ++i)
    {
        const auto vectorElementRight = readElement(inputPtrRight, i);
        normRight += vectorElementRight * vectorElementRight;
    }
    for (uint64_t i = dimRight; i < dimLeft; ++i)
    {
        const auto vectorElementLeft = readElement(inputPtrLeft, i);
        normLeft += vectorElementLeft * vectorElementLeft;
    }

    const double denom = std::sqrt(normLeft * normRight);
    if (denom <= 0.0)
    {
        return 0.0;
    }
    /// Rounding can push the result for nearly parallel vectors past -1 or 1.
    return std::clamp(dot / denom, -1.0, 1.0);
}
}

VarVal CosSimPhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    const auto leftVal = leftPhysicalFunction.execute(record, arena);
    const auto rightVal = rightPhysicalFunction.execute(record, arena);

    nautilus::val<double> similarity{0.0};
    const auto computeSimilarity = [&]
    {
        const auto leftValue = leftVal.getRawValueAs<VariableSizedData>();
        const auto rightValue = rightVal.getRawValueAs<VariableSizedData>();
        similarity = nautilus::invoke(
            computeCosineSimilarity, leftValue.getContent(), leftValue.getSize(), rightValue.getContent(), rightValue.getSize());
    };

    nautilus::val<bool> isNull{false};
    if (outputType.nullable)
    {
        isNull = leftVal.isNull() or rightVal.isNull();
        nautilus::If(not isNull, [&] { computeSimilarity(); });
    }
    else
    {
        computeSimilarity();
    }
    return VarVal{similarity, outputType.nullable, isNull}.castToType(outputType.type);
}

std::string CosSimPhysicalFunction::describe() const
{
    return fmt::format("COSINE_SIMILARITY({}, {})", leftPhysicalFunction.describe(), rightPhysicalFunction.describe());
}

/// NOLINTNEXTLINE(readability-identifier-naming)
PhysicalFunctionRegistryReturnType
CosSimPhysicalFunction::createCOSINE_SIMILARITY(PhysicalFunctionRegistryArguments physicalFunctionRegistryArguments)
{
    PRECONDITION(physicalFunctionRegistryArguments.childFunctions.size() == 2, "COSINE_SIMILARITY requires exactly two child functions");
    return CosSimPhysicalFunction{
        physicalFunctionRegistryArguments.childFunctions[0],
        physicalFunctionRegistryArguments.childFunctions[1],
        physicalFunctionRegistryArguments.outputType};
}
}
