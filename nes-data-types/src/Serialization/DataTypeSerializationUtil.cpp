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

#include <Serialization/DataTypeSerializationUtil.hpp>

#include <optional>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <SerializableDataType.pb.h>

namespace NES
{

SerializableDataType* DataTypeSerializationUtil::serializeDataType(const DataType& dataType, SerializableDataType* serializedDataType)
{
    auto serializedPhysicalTypeEnum = SerializableDataType_Type();
    if (!SerializableDataType_Type_Parse(magic_enum::enum_name(dataType.type), &serializedPhysicalTypeEnum))
    {
        throw CannotSerialize("Failed to parse SerializableDataType_Type from {}", magic_enum::enum_name(dataType.type));
    }
    serializedDataType->set_type(serializedPhysicalTypeEnum);
    serializedDataType->set_nullable(dataType.nullable);
    /// The caller may pass a reused message, so we reset the members that we do not set unconditionally.
    serializedDataType->clear_type_name();
    serializedDataType->clear_fields();
    if (dataType.typeName.has_value())
    {
        serializedDataType->set_type_name(*dataType.typeName);
    }
    for (const auto& [fieldName, fieldType] : dataType.fields)
    {
        auto* serializedField = serializedDataType->add_fields();
        serializedField->set_name(std::string{fieldName.getOriginalString()});
        serializeDataType(fieldType, serializedField->mutable_type());
    }
    return serializedDataType;
}

DataType DataTypeSerializationUtil::deserializeDataType(const SerializableDataType& serializedDataType)
{
    auto type = magic_enum::enum_cast<DataType::Type>(serializedDataType.type());
    if (!type)
    {
        /// from https://protobuf.dev/programming-guides/proto3/#enum:
        ///
        /// During deserialization, unrecognized enum values will be preserved in the message [...]
        /// In [...] C++ and Go, the unknown enum value is simply stored as its underlying integer representation.
        throw CannotDeserialize(
            "Encountered illegal enum value for {}! Got {} but enum only goes up to {}",
            magic_enum::enum_type_name<DataType::Type>(),
            static_cast<std::underlying_type_t<DataType::Type>>(serializedDataType.type()),
            magic_enum::enum_values<DataType::Type>().size());
    }
    const auto nullable = serializedDataType.nullable() ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE;
    if (*type == DataType::Type::STRUCT)
    {
        if (not serializedDataType.has_type_name())
        {
            throw CannotDeserialize("Encountered a STRUCT data type without a type name");
        }
        std::vector<std::pair<Identifier, DataType>> fields;
        fields.reserve(serializedDataType.fields_size());
        for (const auto& serializedField : serializedDataType.fields())
        {
            /// An unset type would silently be read as the default value of the message, i.e., as UINT8.
            if (not serializedField.has_type())
            {
                throw CannotDeserialize(
                    "Field {} of STRUCT data type {} has no type", serializedField.name(), serializedDataType.type_name());
            }
            auto fieldName = Identifier::tryParse(serializedField.name());
            if (not fieldName.has_value())
            {
                throw CannotDeserialize(
                    "Field name {} of STRUCT data type {} is not a valid identifier: {}",
                    serializedField.name(),
                    serializedDataType.type_name(),
                    fieldName.error().what());
            }
            fields.emplace_back(std::move(fieldName.value()), deserializeDataType(serializedField.type()));
        }
        return DataType{nullable, serializedDataType.type_name(), std::move(fields)};
    }
    return DataType{*type, nullable, serializedDataType.has_type_name() ? std::optional{serializedDataType.type_name()} : std::nullopt};
}

}
