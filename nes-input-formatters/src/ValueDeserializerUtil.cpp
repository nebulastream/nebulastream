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

#include <ValueDeserializerUtil.hpp>

#include <algorithm>
#include <cstddef>
#include <expected>
#include <memory>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/Record.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <ErrorHandling.hpp>
#include <ValueDeserializer.hpp>
#include <ValueDeserializerRegistry.hpp>

namespace NES
{

namespace
{
/// Resolve a potentially nested subfield name for a STRUCT data type. If a subfield by this name exists, return void.
/// Otherwise, return an error message as string.
std::expected<void, std::string> resolveSubfieldPath(const DataType& fieldType, const std::span<const Identifier> subfieldPath)
{
    const DataType* currentType = &fieldType;
    for (const auto& subfieldName : subfieldPath)
    {
        if (currentType->type != DataType::Type::STRUCT)
        {
            return std::unexpected{
                fmt::format("'{}' is not a subfield, because its parent is of non-STRUCT type {}", subfieldName, *currentType)};
        }
        /// Subfield names are stored as plain strings, parse them to compare them with SQL identifier semantics.
        const auto subfield = std::ranges::find_if(
            currentType->fields,
            [&subfieldName](const auto& nameAndType)
            {
                const auto parsedName = Identifier::tryParse(nameAndType.first);
                return parsedName.has_value() and parsedName.value() == subfieldName;
            });
        if (subfield == currentType->fields.end())
        {
            return std::unexpected{fmt::format(
                "'{}' is not a subfield of {}. Known subfields: {}",
                subfieldName,
                *currentType,
                fmt::join(currentType->fields | std::views::keys, ", "))};
        }
        currentType = &subfield->second;
    }
    return {};
}
}

std::unordered_map<Record::RecordFieldIdentifier, std::string> parseValueDeserializerOverrides(
    const std::string& overrides, const std::vector<Record::RecordFieldIdentifier>& fieldNames, const std::vector<DataType>& fieldTypes)
{
    PRECONDITION(
        fieldNames.size() == fieldTypes.size(),
        "No. fields ({}) must be equal to no. data types ({})",
        fieldNames.size(),
        fieldTypes.size());
    std::unordered_map<Record::RecordFieldIdentifier, std::string> deserializerTypes;
    /// Ignore the commas within quoted field names.
    for (const auto& entry : splitOnMultipleDelimiters(overrides, {','}, {'"'}))
    {
        const auto separator = entry.find(':');
        if (separator == std::string_view::npos)
        {
            throw InvalidConfigParameter(
                "VALUE_DESERIALIZERS entry '{}' is not of the form [FIELD-NAME]:[DESERIALIZER-KEY]", escapeSpecialCharacters(entry));
        }
        const auto configuredName = QualifiedIdentifier::tryParse(trimWhiteSpaces(entry.substr(0, separator)));
        if (not configuredName.has_value())
        {
            throw InvalidConfigParameter(
                "VALUE_DESERIALIZERS entry '{}' does not start with a valid field name: {}",
                escapeSpecialCharacters(entry),
                configuredName.error().what());
        }
        /// The configured name is a field name, optionally followed by a path of subfields if the field type is a STRUCT: [FIELD-NAME].[SUBFIELD].[SUBFIELD]...
        /// As field names may be qualified themselves, every field whose name is a prefix of the configured name is a candidate and we might find ambiguous identifiers in the mapping.
        /// In this case, we need to throw an error.
        const std::span<const Identifier> configuredParts{configuredName->begin(), configuredName->end()};
        size_t numberOfMatches = 0;
        std::vector<std::string> subfieldErrors;
        for (const auto& [fieldName, fieldType] : std::views::zip(fieldNames, fieldTypes))
        {
            if (fieldName.size() > configuredParts.size() or not std::ranges::equal(fieldName, configuredParts.first(fieldName.size())))
            {
                continue;
            }
            if (const auto resolved = resolveSubfieldPath(fieldType, configuredParts.subspan(fieldName.size())); resolved.has_value())
            {
                ++numberOfMatches;
            }
            else
            {
                subfieldErrors.push_back(fmt::format("field '{}': {}", fieldName, resolved.error()));
            }
        }
        /// Ignoring an entry that names no (sub)field of the schema would hide a typo until someone wonders why the configured
        /// deserializer never ran.
        if (numberOfMatches == 0 and not subfieldErrors.empty())
        {
            throw InvalidConfigParameter(
                "VALUE_DESERIALIZERS configures a deserializer for '{}', which names no subfield of the schema: {}",
                configuredName.value(),
                fmt::join(subfieldErrors, "; "));
        }
        if (numberOfMatches == 0)
        {
            throw InvalidConfigParameter(
                "VALUE_DESERIALIZERS configures a deserializer for the field '{}', which is not part of the schema. Known fields: {}",
                configuredName.value(),
                fmt::join(fieldNames, ", "));
        }
        if (numberOfMatches > 1)
        {
            throw InvalidConfigParameter(
                "VALUE_DESERIALIZERS entry '{}' is ambiguous, it names {} (sub)fields of the schema",
                escapeSpecialCharacters(entry),
                numberOfMatches);
        }
        deserializerTypes[configuredName.value()] = std::string{trimWhiteSpaces(entry.substr(separator + 1))};
    }
    return deserializerTypes;
}

std::unique_ptr<ValueDeserializer> provideValueDeserializer(const std::string& deserializerType, const ValueDeserializerConfig& config)
{
    /// Resolve the "Nullable" member
    const std::string completeDeserializerName = config.nullable ? "Nullable" + deserializerType : deserializerType;
    const ValueDeserializerRegistryArguments arguments{.quoted = config.quoted, .hasTrailingSpaces = config.hasTrailingSpaces};
    if (const auto deserializerFactory = ValueDeserializerRegistry::instance().find(completeDeserializerName))
    {
        return (*deserializerFactory)(arguments);
    }
    throw UnknownValueDeserializerType("Unknown Value Deserializer: {}", deserializerType);
}
}
