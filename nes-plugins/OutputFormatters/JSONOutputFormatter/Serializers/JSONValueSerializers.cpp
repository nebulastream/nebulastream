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

#include <JSONValueSerializers.hpp>

#include <cmath>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <simdjson.h>
#include <magic_enum/magic_enum.hpp>

#include <DataTypes/DataType.hpp>
#include <DataTypes/StructData.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <OutputFormatters/OutputFormatterUtil.hpp>
#include <OutputFormatters/ValueSerializer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <ValueSerializerRegistry.hpp>
#include <function.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_ptr.hpp>

namespace NES::JSONValueSerializer
{

/// Escapes a raw byte string into a quoted JSON string literal. simdjson's string builder performs
/// RFC 8259-conformant escaping (\b \f \n \r \t \" \\ short forms, \uXXXX for the remaining control
/// characters) with a SIMD fast path that scans for characters needing escaping.
std::string escapeAsJsonString(const std::string_view input)
{
    simdjson::builder::string_builder builder;
    builder.escape_and_append_with_quotes(input);
    return std::string{builder.view().value()};
}

uint64_t serializeChar(
    const char value,
    int8_t* bufferStartingAddress,
    const uint64_t remainingSpace,
    TupleBuffer* tupleBuffer,
    AbstractBufferProvider* bufferProvider)
{
    const std::string serializedValue = escapeAsJsonString(std::string(1, value));
    return writeValueToBuffer(
        serializedValue.data(), serializedValue.size(), remainingSpace, tupleBuffer, bufferProvider, bufferStartingAddress);
}

uint64_t serializeVarsized(
    const int8_t* valueAddress,
    const uint64_t valueSize,
    int8_t* bufferStartingAddress,
    const uint64_t remainingSpace,
    TupleBuffer* tupleBuffer,
    AbstractBufferProvider* bufferProvider)
{
    const std::string serializedValue = escapeAsJsonString(std::string(reinterpret_cast<const char*>(valueAddress), valueSize));
    return writeValueToBuffer(
        serializedValue.data(), serializedValue.size(), remainingSpace, tupleBuffer, bufferProvider, bufferStartingAddress);
}

/// JSON has no literals for NaN or infinity, so non-finite values are written as null.
template <std::floating_point T>
uint64_t serializeFloat(
    const T value,
    int8_t* bufferStartingAddress,
    const uint64_t remainingSpace,
    TupleBuffer* tupleBuffer,
    AbstractBufferProvider* bufferProvider)
{
    const std::string serializedValue = std::isfinite(value) ? formatFloat(value) : "null";
    return writeValueToBuffer(
        serializedValue.data(), serializedValue.size(), remainingSpace, tupleBuffer, bufferProvider, bufferStartingAddress);
}

/// Write the delimiting bracket / comma + the field-name of a struct's field
uint64_t writeStructFieldPrefix(
    const bool isFirstField,
    const char* fieldIdentifier,
    const uint64_t remainingSpace,
    TupleBuffer* buffer,
    AbstractBufferProvider* bufferProvider,
    int8_t* bufferAddress)
{
    std::string out = isFirstField ? std::string("{\"") : std::string(",\"");
    out += fieldIdentifier;
    out += "\":";
    return writeValueToBuffer(out.data(), out.size(), remainingSpace, buffer, bufferProvider, bufferAddress);
}
}

namespace NES
{
nautilus::val<uint64_t> JSONCHARValueSerializer::serializeAndWrite(
    const VarVal& value,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    const nautilus::val<int8_t*>& startingAddress,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>&,
    const std::unordered_map<DataType::Type, std::string>&,
    const DataType&,
    const QualifiedIdentifier&) const
{
    const auto castedVal = value.getRawValueAs<nautilus::val<char>>();
    return nautilus::invoke(
        JSONValueSerializer::serializeChar, castedVal, startingAddress, remainingSize, recordBuffer.getReference(), bufferProvider);
}

nautilus::val<uint64_t> JSONVARSIZEDValueSerializer::serializeAndWrite(
    const VarVal& value,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    const nautilus::val<int8_t*>& startingAddress,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>&,
    const std::unordered_map<DataType::Type, std::string>&,
    const DataType&,
    const QualifiedIdentifier&) const
{
    const auto castedVal = value.getRawValueAs<VariableSizedData>();
    return nautilus::invoke(
        JSONValueSerializer::serializeVarsized,
        castedVal.getContent(),
        castedVal.getSize(),
        startingAddress,
        remainingSize,
        recordBuffer.getReference(),
        bufferProvider);
}

nautilus::val<uint64_t> JSONF32ValueSerializer::serializeAndWrite(
    const VarVal& value,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    const nautilus::val<int8_t*>& startingAddress,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>&,
    const std::unordered_map<DataType::Type, std::string>&,
    const DataType&,
    const QualifiedIdentifier&) const
{
    const auto castedVal = value.getRawValueAs<nautilus::val<float>>();
    return nautilus::invoke(
        JSONValueSerializer::serializeFloat<float>, castedVal, startingAddress, remainingSize, recordBuffer.getReference(), bufferProvider);
}

nautilus::val<uint64_t> JSONF64ValueSerializer::serializeAndWrite(
    const VarVal& value,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    const nautilus::val<int8_t*>& startingAddress,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>&,
    const std::unordered_map<DataType::Type, std::string>&,
    const DataType&,
    const QualifiedIdentifier&) const
{
    const auto castedVal = value.getRawValueAs<nautilus::val<double>>();
    return nautilus::invoke(
        JSONValueSerializer::serializeFloat<double>,
        castedVal,
        startingAddress,
        remainingSize,
        recordBuffer.getReference(),
        bufferProvider);
}

nautilus::val<uint64_t> JSONSTRUCTValueSerializer::serializeAndWrite(
    const VarVal& value,
    const nautilus::val<uint64_t>& remainingSize,
    const RecordBuffer& recordBuffer,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider,
    const nautilus::val<int8_t*>& startingAddress,
    const std::unordered_map<Record::RecordFieldIdentifier, std::string>& fieldSerde,
    const std::unordered_map<DataType::Type, std::string>& defaultSerde,
    const DataType& fieldType,
    const QualifiedIdentifier& fieldName) const
{
    const auto structData = value.getRawValueAs<StructData>();
    nautilus::val<uint64_t> bytesWritten{0};

    for (nautilus::static_val<uint64_t> i = 0; i < structData.getNumFields(); ++i)
    {
        /// Get subfield name from fieldType, because the field name out of the structdata value does not survive the trace.
        const auto& [subFieldName, subFieldType] = fieldType.fields.at(i);

        /// Try to create the serializer for this subfield
        constexpr ValueSerializerConfig config{.quoted = true};
        const QualifiedIdentifier subFieldIdentifier = fieldName + subFieldName;
        /// Check if there is a specific serde configured for this subfield. If not, result to the default for this type.
        std::string serdeKey;
        if (const auto it = fieldSerde.find(subFieldIdentifier); it != fieldSerde.end())
        {
            serdeKey = it->second;
        }
        else if (const auto it2 = defaultSerde.find(subFieldType.type); it2 != defaultSerde.end())
        {
            serdeKey = it2->second;
        }
        else
        {
            throw UnknownValueSerializerType("No ValueSerializer configured for DataType {}", magic_enum::enum_name(subFieldType.type));
        }
        const std::unique_ptr<ValueSerializer> subFieldSerializer = provideValueSerializer(serdeKey, config);

        /// Write either the delimiting curly bracket or a comma + the subfield name.
        /// Like top-level fields, struct subfields are keyed by their canonical name in JSON documents.
        bytesWritten += nautilus::invoke(
            JSONValueSerializer::writeStructFieldPrefix,
            nautilus::val<uint64_t>{i} == nautilus::val<uint64_t>{0},
            nautilus::val<const char*>{subFieldName.getCanonicalCString()},
            remainingSize - bytesWritten,
            recordBuffer.getReference(),
            bufferProvider,
            startingAddress + bytesWritten);

        /// Serializer the subfield value and write
        bytesWritten += subFieldSerializer->serializeAndWrite(
            structData.at(i),
            remainingSize - bytesWritten,
            recordBuffer,
            bufferProvider,
            startingAddress + bytesWritten,
            fieldSerde,
            defaultSerde,
            subFieldType,
            subFieldIdentifier);
    }
    /// Write closing bracket and return the number of bytes that were written into main buffer memory
    bytesWritten += nautilus::invoke(
        writeValueToBuffer,
        nautilus::val<const char*>("}"),
        nautilus::val<size_t>{1},
        remainingSize - bytesWritten,
        recordBuffer.getReference(),
        bufferProvider,
        startingAddress + bytesWritten);
    return bytesWritten;
}

ValueSerializerRegistryReturnType JSONCHARValueSerializer::provideSerializer(ValueSerializerRegistryArguments)
{
    return std::make_unique<JSONCHARValueSerializer>();
}

ValueSerializerRegistryReturnType JSONVARSIZEDValueSerializer::provideSerializer(ValueSerializerRegistryArguments)
{
    return std::make_unique<JSONVARSIZEDValueSerializer>();
}

ValueSerializerRegistryReturnType JSONF32ValueSerializer::provideSerializer(ValueSerializerRegistryArguments)
{
    return std::make_unique<JSONF32ValueSerializer>();
}

ValueSerializerRegistryReturnType JSONF64ValueSerializer::provideSerializer(ValueSerializerRegistryArguments)
{
    return std::make_unique<JSONF64ValueSerializer>();
}

ValueSerializerRegistryReturnType JSONSTRUCTValueSerializer::provideSerializer(ValueSerializerRegistryArguments)
{
    return std::make_unique<JSONSTRUCTValueSerializer>();
}
}
