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
#include <utility>
#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Interface/VarsizedResolver.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <magic_enum/magic_enum.hpp>
#include <nautilus/val_arith.hpp>
#include <nautilus/val_bool.hpp>
#include <nautilus/val_ptr.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <val_memcpy.hpp>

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

VarVal createNautilusNullValue(const DataType& physicalType, ArenaRef& arena)
{
    const auto nullFlag = nautilus::val<bool>{true};
    switch (physicalType.type)
    {
        case DataType::Type::BOOLEAN:
            return {nautilus::val<bool>{false}, true, nullFlag};
        case DataType::Type::INT8:
            return {nautilus::val<int8_t>{0}, true, nullFlag};
        case DataType::Type::INT16:
            return {nautilus::val<int16_t>{0}, true, nullFlag};
        case DataType::Type::INT32:
            return {nautilus::val<int32_t>{0}, true, nullFlag};
        case DataType::Type::INT64:
            return {nautilus::val<int64_t>{0}, true, nullFlag};
        case DataType::Type::UINT8:
            return {nautilus::val<uint8_t>{0}, true, nullFlag};
        case DataType::Type::UINT16:
            return {nautilus::val<uint16_t>{0}, true, nullFlag};
        case DataType::Type::UINT32:
            return {nautilus::val<uint32_t>{0}, true, nullFlag};
        case DataType::Type::UINT64:
            return {nautilus::val<uint64_t>{0}, true, nullFlag};
        case DataType::Type::FLOAT32:
            return {nautilus::val<float>{0}, true, nullFlag};
        case DataType::Type::FLOAT64:
            return {nautilus::val<double>{0}, true, nullFlag};
        case DataType::Type::CHAR:
            return {nautilus::val<char>{0}, true, nullFlag};
        case DataType::Type::VARSIZED:
            return {VariableSizedData(nautilus::val<int8_t*>{nullptr}, nautilus::val<uint64_t>{0}), true, nullFlag};
        case DataType::Type::STRUCT: {
            /// Allocate space for the struct and fill it with 0.
            const nautilus::val<int8_t*> buffer = arena.allocateMemory(physicalType.getSizeInBytesWithoutNull());
            nautilus::memset(buffer, 0, physicalType.getSizeInBytesWithoutNull());
            const StructData structData{buffer, physicalType.fields, false, inlineVarSizedLoader(), inlineVarSizedStore()};
            return VarVal{structData, true, nullFlag};
        }
        case DataType::Type::UNDEFINED:
            throw UnknownDataType("There is no null value of type {}", magic_enum::enum_name(physicalType.type));
    }
    std::unreachable();
}

VarVal createNautilusMinValue(const DataType::Type physicalType)
{
    switch (physicalType)
    {
        case DataType::Type::INT8:
            return createNautilusConstValue(std::numeric_limits<int8_t>::min(), physicalType);
        case DataType::Type::INT16:
            return createNautilusConstValue(std::numeric_limits<int16_t>::min(), physicalType);
        case DataType::Type::INT32:
            return createNautilusConstValue(std::numeric_limits<int32_t>::min(), physicalType);
        case DataType::Type::INT64:
            return createNautilusConstValue(std::numeric_limits<int64_t>::min(), physicalType);
        case DataType::Type::UINT8:
            return createNautilusConstValue(std::numeric_limits<uint8_t>::min(), physicalType);
        case DataType::Type::UINT16:
            return createNautilusConstValue(std::numeric_limits<uint16_t>::min(), physicalType);
        case DataType::Type::UINT32:
            return createNautilusConstValue(std::numeric_limits<uint32_t>::min(), physicalType);
        case DataType::Type::UINT64:
            return createNautilusConstValue(std::numeric_limits<uint64_t>::min(), physicalType);
        case DataType::Type::FLOAT32:
            return createNautilusConstValue(std::numeric_limits<float>::min(), physicalType);
        case DataType::Type::FLOAT64:
            return createNautilusConstValue(std::numeric_limits<double>::min(), physicalType);
        default: {
            throw UnknownDataType("Physical Type: type {} is currently not implemented", magic_enum::enum_name(physicalType));
        }
    }
    throw UnknownDataType("Physical Type: type {} is not a BasicPhysicalType", magic_enum::enum_name(physicalType));
}

VarVal createNautilusMaxValue(const DataType::Type physicalType)
{
    switch (physicalType)
    {
        case DataType::Type::INT8:
            return createNautilusConstValue(std::numeric_limits<int8_t>::max(), physicalType);
        case DataType::Type::INT16:
            return createNautilusConstValue(std::numeric_limits<int16_t>::max(), physicalType);
        case DataType::Type::INT32:
            return createNautilusConstValue(std::numeric_limits<int32_t>::max(), physicalType);
        case DataType::Type::INT64:
            return createNautilusConstValue(std::numeric_limits<int64_t>::max(), physicalType);
        case DataType::Type::UINT8:
            return createNautilusConstValue(std::numeric_limits<uint8_t>::max(), physicalType);
        case DataType::Type::UINT16:
            return createNautilusConstValue(std::numeric_limits<uint16_t>::max(), physicalType);
        case DataType::Type::UINT32:
            return createNautilusConstValue(std::numeric_limits<uint32_t>::max(), physicalType);
        case DataType::Type::UINT64:
            return createNautilusConstValue(std::numeric_limits<uint64_t>::max(), physicalType);
        case DataType::Type::FLOAT32:
            return createNautilusConstValue(std::numeric_limits<float>::max(), physicalType);
        case DataType::Type::FLOAT64:
            return createNautilusConstValue(std::numeric_limits<double>::max(), physicalType);
        default: {
            throw UnknownDataType("Physical Type: type {} is currently not implemented", magic_enum::enum_name(physicalType));
        }
    }
}
}
