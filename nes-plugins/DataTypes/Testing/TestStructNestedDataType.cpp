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

#include <TestStructNestedDataType.hpp>

#include <string>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Identifiers/Identifier.hpp>
#include <DataTypeRegistry.hpp>

namespace NES
{
DataTypeRegistryReturnType provideTestStructNestedDataType(const DataTypeRegistryArguments args)
{
    /// Quoted (case-sensitive) field names keep their mixed-case spelling as canonical name, e.g. as JSON keys.
    std::vector<std::pair<Identifier, DataType>> fields;
    fields.emplace_back(
        Identifier::parse("\"Name\""), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE));
    fields.emplace_back(
        Identifier::parse("\"Age\""), DataTypeProvider::provideDataType(DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE));
    fields.emplace_back(
        Identifier::parse("\"Address\""), DataTypeProvider::provideDataType("TestStruct", DataType::NULLABLE::NOT_NULLABLE));

    return DataType{args.nullable, "TestStructNested", std::move(fields)};
}
}
