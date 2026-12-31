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

#include <Functions/FromBase64PhysicalFunction.hpp>

#include <cstdint>
#include <string>
#include <utility>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <nautilus/effects.hpp>
#include <nautilus/function.hpp>
#include <openssl/evp.h>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <val_arith.hpp>

namespace NES
{

FromBase64PhysicalFunction::FromBase64PhysicalFunction(PhysicalFunction childPhysicalFunction)
    : childPhysicalFunction(std::move(childPhysicalFunction))
{
}

namespace
{
/// Native function called via nautilus::invoke to decode base64 using OpenSSL.
/// Returns the actual decoded size written to outputPtr.
uint64_t decodeBase64(int8_t* inputPtr, uint64_t inputSize, int8_t* outputPtr)
{
    /// OpenSSL EVP API requires unsigned char* but we use int8_t* throughout
    const auto decodedLen = EVP_DecodeBlock(
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        reinterpret_cast<unsigned char*>(outputPtr),
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast)
        reinterpret_cast<const unsigned char*>(inputPtr),
        static_cast<int>(inputSize));

    if (decodedLen < 0)
    {
        return 0;
    }

    /// EVP_DecodeBlock doesn't account for padding — subtract padding bytes
    auto actualLen = static_cast<uint64_t>(decodedLen);
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic) index into caller-provided buffer to check base64 padding characters
    if (inputSize >= 1 && inputPtr[inputSize - 1] == '=')
    {
        --actualLen;
    }
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic) index into caller-provided buffer to check base64 padding characters
    if (inputSize >= 2 && inputPtr[inputSize - 2] == '=')
    {
        --actualLen;
    }
    return actualLen;
}
}

VarVal FromBase64PhysicalFunction::execute(const Record& record, ArenaRef& arena) const
{
    const auto inputValue = childPhysicalFunction.execute(record, arena).getRawValueAs<VariableSizedData>();
    const auto inputSize = inputValue.getSize();

    /// Base64 output is at most 3/4 of input size
    const auto maxOutputSize = inputSize / nautilus::val<uint64_t>(4) * nautilus::val<uint64_t>(3);
    auto output = arena.allocateVariableSizedData(maxOutputSize);

    auto actualSize = nautilus::invoke<nautilus::no_throw>(decodeBase64, inputValue.getContent(), inputSize, output.getContent());
    return VariableSizedData(output.getContent(), actualSize);
}

/// NOLINTNEXTLINE(readability-identifier-naming, readability-convert-member-functions-to-static)
PhysicalFunctionRegistryReturnType
FromBase64PhysicalFunction::createFROM_BASE64(PhysicalFunctionRegistryArguments physicalFunctionRegistryArguments)
{
    PRECONDITION(physicalFunctionRegistryArguments.childFunctions.size() == 1, "FROM_BASE64 function must have exactly one child function");
    return FromBase64PhysicalFunction(physicalFunctionRegistryArguments.childFunctions[0]);
}

std::string FromBase64PhysicalFunction::describe() const
{
    return fmt::format("FROM_BASE64({})", childPhysicalFunction.describe());
}

}
