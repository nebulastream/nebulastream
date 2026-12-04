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

#include <JSONOutputFormatter.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <memory>
#include <ostream>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <OutputFormatters/OutputFormatter.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <OutputFormatters/OutputFormatterUtil.hpp>
#include <OutputFormatters/ValueSerializer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <fmt/format.h>
#include <std/cstring.h>
#include <ErrorHandling.hpp>
#include <OutputFormatterRegistry.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_concepts.hpp>
#include <val_ptr.hpp>

namespace NES
{
namespace
{
uint64_t writePreValueContents(
    const bool isFirstField,
    const char* fieldIdentifier,
    const uint64_t remainingSpace,
    TupleBuffer* buffer,
    AbstractBufferProvider* bufferProvider,
    int8_t* bufferAddress)
{
    std::string preValueContentString = "\"" + std::string(fieldIdentifier) + "\":";
    if (isFirstField)
    {
        preValueContentString = "{" + preValueContentString;
    }
    return writeValueToBuffer(
        preValueContentString.data(), preValueContentString.size(), remainingSpace, buffer, bufferProvider, bufferAddress);
}

void writeValue(
    const VarVal& value,
    const nautilus::val<int8_t*>& fieldPointer,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    nautilus::val<uint64_t>& written,
    nautilus::val<uint64_t>& currentRemainingSize,
    const std::string& serializerType,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>& fieldSerde,
    const std::unordered_map<DataType::Type, std::string>& defaultSerde,
    const DataType& fieldType,
    const QualifiedIdentifier& fieldName)
{
    constexpr ValueSerializerConfig config{.quoted = true};
    const std::unique_ptr<ValueSerializer> valueSerializer = provideValueSerializer(serializerType, config);
    const nautilus::val<uint64_t> amountWritten = valueSerializer->serializeAndWrite(
        value, currentRemainingSize, recordBuffer, bufferProvider, fieldPointer, fieldSerde, defaultSerde, fieldType, fieldName);
    written += amountWritten;
    currentRemainingSize -= amountWritten;
}
}

JSONOutputFormatter::JSONOutputFormatter(
    const std::vector<Record::RecordFieldIdentifier>& fieldNames,
    const std::vector<DataType>& fieldTypes,
    const JSONOutputFormatterConfig& config)
    : OutputFormatter(fieldNames)
    , canonicalFieldNames(
          fieldNames | std::views::transform([](const auto& id) { return fmt::format("{}", id); }) | std::ranges::to<std::vector>())
{
    serializerTypes[DataType::Type::UINT8] = "DefaultUINT8";
    serializerTypes[DataType::Type::UINT16] = "DefaultUINT16";
    serializerTypes[DataType::Type::UINT32] = "DefaultUINT32";
    serializerTypes[DataType::Type::UINT64] = "DefaultUINT64";
    serializerTypes[DataType::Type::INT8] = "DefaultINT8";
    serializerTypes[DataType::Type::INT16] = "DefaultINT16";
    serializerTypes[DataType::Type::INT32] = "DefaultINT32";
    serializerTypes[DataType::Type::INT64] = "DefaultINT64";
    serializerTypes[DataType::Type::FLOAT32] = "JSONF32";
    serializerTypes[DataType::Type::FLOAT64] = "JSONF64";
    serializerTypes[DataType::Type::BOOLEAN] = "DefaultBOOL";
    serializerTypes[DataType::Type::CHAR] = "JSONCHAR";
    serializerTypes[DataType::Type::VARSIZED] = "JSONVARSIZED";
    serializerTypes[DataType::Type::STRUCT] = "JSONSTRUCT";

    /// Override the datatype defaults for the fields that the user configured a serializer for
    fieldSerializerTypes = parseValueSerializerOverrides(config.valueSerializers, this->fieldNames, fieldTypes);
}

nautilus::val<uint64_t> JSONOutputFormatter::writeFormattedValue(
    const VarVal& value,
    const DataType& fieldType,
    uint64_t fieldIndex,
    const nautilus::val<int8_t*>& fieldPointer,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider) const
{
    nautilus::val<uint64_t> written{0};
    nautilus::val<uint64_t> currentRemainingSize = remainingSize;

    /// The identifier of the current field, which should be prepended to the value
    /// Important field name must be valid at execution time, thats why we don't calculate the canonicalisation during tracing but in ctor
    const nautilus::val<const char*> fieldName{canonicalFieldNames.at(fieldIndex).c_str()};
    /// Write the pre-value content
    const nautilus::val<uint64_t> amountWritten = nautilus::invoke(
        writePreValueContents,
        nautilus::val<uint64_t>(fieldIndex) == nautilus::val<uint64_t>(0),
        fieldName,
        currentRemainingSize,
        recordBuffer.getReference(),
        bufferProvider,
        fieldPointer);
    written += amountWritten;
    currentRemainingSize -= amountWritten;

    /// Handle NULL values and write value
    if (value.isNullable())
    {
        if (value.isNull())
        {
            const nautilus::val<uint64_t> amountWritten = nautilus::invoke(
                writeValueToBuffer,
                nautilus::val<const char*>{"null"},
                nautilus::val<size_t>{4},
                currentRemainingSize,
                recordBuffer.getReference(),
                bufferProvider,
                fieldPointer + written);
            written += amountWritten;
            currentRemainingSize -= amountWritten;
        }
        else
        {
            writeValue(
                value,
                fieldPointer + written,
                recordBuffer,
                bufferProvider,
                written,
                currentRemainingSize,
                getSerializerType(fieldNames.at(fieldIndex), fieldType.type),
                fieldSerializerTypes,
                serializerTypes,
                fieldType,
                fieldNames.at(fieldIndex));
        }
    }
    else
    {
        writeValue(
            value,
            fieldPointer + written,
            recordBuffer,
            bufferProvider,
            written,
            currentRemainingSize,
            getSerializerType(fieldNames.at(fieldIndex), fieldType.type),
            fieldSerializerTypes,
            serializerTypes,
            fieldType,
            fieldNames.at(fieldIndex));
    }

    /// Either write a , or a }\n depending on if this is the last value of the record
    const nautilus::val<const char*> delimiter
        = nautilus::val<uint64_t>(fieldIndex) == nautilus::val<uint64_t>(fieldNames.size()) - 1 ? "}\n" : ",";

    const nautilus::val<size_t> delimiterSize
        = nautilus::val<uint64_t>(fieldIndex) == nautilus::val<uint64_t>(fieldNames.size()) - 1 ? 2 : 1;

    written += nautilus::invoke(
        writeValueToBuffer,
        delimiter,
        delimiterSize,
        currentRemainingSize,
        recordBuffer.getReference(),
        bufferProvider,
        fieldPointer + written);
    return written;
}

Schema<QualifiedErasedConfigField, Ordered> JSONOutputFormatter::getConfigSchema()
{
    /// The JSON output formatter declares no config parameters.
    return Schema<QualifiedErasedConfigField, Ordered>{std::vector<QualifiedErasedConfigField>{}};
}

std::expected<JSONOutputFormatterConfig, Exception> JSONOutputFormatterConfig::fromConfig(const InstantiatedConfig& config)
{
    return JSONOutputFormatterConfig{config.get(OutputFormatterDescriptor::VALUE_SERIALIZERS)};
}

std::ostream& operator<<(std::ostream& out, const JSONOutputFormatter&)
{
    return out << fmt::format("JSONOutputFormatter()");
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
std::unique_ptr<OutputFormatter> JSONOutputFormatter::provideFormatter(OutputFormatterRegistryArguments arguments)
{
    /// The config struct is empty, but the getAs still validates that the descriptor was built for this formatter.
    const auto& config = arguments.descriptor.getConfig().getAs<JSONOutputFormatterConfig>();
    return std::make_unique<JSONOutputFormatter>(arguments.fieldNames, arguments.fieldTypes, config);
}
}
