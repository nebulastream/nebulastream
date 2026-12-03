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

#include <Util.hpp>

#include <cstddef>
#include <cstdint>
#include <limits>
#include <DataTypes/DataType.hpp>
#include <DataTypes/NautilusPhysicalTypeTrait.hpp>
#include <DataTypes/VarVal.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
void logProxy(const char* message, const LogLevel logLevel)
{
    /// Calling the logger with the message and the log level
    switch (logLevel)
    {
        case LogLevel::LOG_NONE:
            break;
        case LogLevel::LOG_ERROR:
            NES_ERROR("{}", message);
            break;
        case LogLevel::LOG_WARNING:
            NES_WARNING("{}", message);
            break;
        case LogLevel::LOG_INFO:
            NES_INFO("{}", message);
            break;
        case LogLevel::LOG_DEBUG:
            NES_DEBUG("{}", message);
            break;
        case LogLevel::LOG_TRACE:
            NES_TRACE("{}", message);
            break;
    }
}

VarVal createNautilusMinValue(const NESType& type)
{
    ensureNautilusPhysicalTypeTraitsRegistered();
    if (const auto* trait = type.tryGetTypeTrait<NautilusPhysicalTypeTrait>(); trait != nullptr && trait->createMinValue)
    {
        return trait->createMinValue();
    }
    throw UnknownDataType("Physical Type '{}' does not define a Nautilus minimum value", type);
}

VarVal createNautilusMinValue(const DataType::Type physicalType)
{
    return createNautilusMinValue(DataType{physicalType, DataType::NULLABLE::NOT_NULLABLE}.toNESType());
}

VarVal createNautilusMaxValue(const NESType& type)
{
    ensureNautilusPhysicalTypeTraitsRegistered();
    if (const auto* trait = type.tryGetTypeTrait<NautilusPhysicalTypeTrait>(); trait != nullptr && trait->createMaxValue)
    {
        return trait->createMaxValue();
    }
    throw UnknownDataType("Physical Type '{}' does not define a Nautilus maximum value", type);
}

VarVal createNautilusMaxValue(const DataType::Type physicalType)
{
    return createNautilusMaxValue(DataType{physicalType, DataType::NULLABLE::NOT_NULLABLE}.toNESType());
}
}
