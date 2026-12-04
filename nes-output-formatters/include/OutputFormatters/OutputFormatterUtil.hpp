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

#pragma once


#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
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
#include <Interface/RecordBuffer.hpp>
#include <OutputFormatters/ValueSerializer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ErrorHandling.hpp>
#include <ValueSerializerRegistry.hpp>

namespace NES
{
/// Write the serialized value represented by valuePtr and valueSize completely into the buffer.
/// Child buffers may be allocated if it does not fit completely into the main memory of the tuple buffer.
/// String may span between children or between the main buffer and the first child.
/// RemainingSpace tells the function the amount of space that is left in the main buffer.
/// Will return the amount of bytes written in the main memory of the buffer
inline uint64_t writeValueToBuffer(
    const char* valuePtr,
    const size_t valueSize,
    const uint64_t remainingSpace,
    TupleBuffer* tupleBuffer,
    AbstractBufferProvider* bufferProvider,
    int8_t* bufferStartingAddress)
{
    const std::string_view value{valuePtr, valueSize};
    size_t remainingBytes = value.size();
    uint32_t numOfChildBuffers = tupleBuffer->getNumberOfChildBuffers();
    uint64_t writtenToMainMemory = 0;
    /// Fill up the remaing space in the main tuple buffer before allocating any child buffers
    if (numOfChildBuffers == 0)
    {
        const size_t fitsInMainBuffer = std::min(remainingBytes, remainingSpace);
        writtenToMainMemory += fitsInMainBuffer;
        std::memcpy(bufferStartingAddress, value.data(), fitsInMainBuffer);
        remainingBytes -= fitsInMainBuffer;
        /// Create the first child buffer, if necessary
        if (remainingBytes > 0)
        {
            auto newChildBuffer = bufferProvider->getBufferBlocking();
            (void)tupleBuffer->storeChildBuffer(newChildBuffer);
            ++numOfChildBuffers;
        }
    }
    while (remainingBytes > 0)
    {
        /// Write as many bytes in the latest child buffer as possible and allocate a new one if space does not suffice
        const ChildBufferIndex childIndex{numOfChildBuffers - 1};
        auto lastChildBuffer = tupleBuffer->loadChildBuffer(childIndex);
        const auto bufferOffset = lastChildBuffer.getNumberOfTuples();
        const uint32_t valueOffset = value.size() - remainingBytes;
        const uint64_t writable = std::min(remainingBytes, lastChildBuffer.getBufferSize() - bufferOffset);
        std::memcpy(lastChildBuffer.getAvailableMemoryArea<>().data() + bufferOffset, value.data() + valueOffset, writable);
        remainingBytes -= writable;
        lastChildBuffer.setNumberOfTuples(bufferOffset + writable);
        if (remainingBytes > 0)
        {
            auto newChildBuffer = bufferProvider->getBufferBlocking();
            (void)tupleBuffer->storeChildBuffer(newChildBuffer);
            ++numOfChildBuffers;
        }
    }
    return writtenToMainMemory;
}

/// Config parameters for value serializers
struct ValueSerializerConfig
{
    bool quoted;
};

namespace detail
{
/// Resolve a potentially nested subfield name for a STRUCT data type. If a subfield by this name exists, return void.
/// Otherwise, return an error message as string.
[[nodiscard]] inline std::expected<void, std::string>
resolveSubfieldPath(const DataType& fieldType, const std::span<const Identifier> subfieldPath)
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

/// Resolves the serializer that the user configured for individual fields against the fields of the output schema.
/// The function expects the overrides string to be formatted like this: [FIELD-NAME]:[SERIALIZER-KEY],...
/// A subfield of a STRUCT field is named by appending its path of subfield names: [FIELD-NAME].[SUBFIELD]...:[SERIALIZER-KEY].
/// The returned map is keyed by the configured name, i.e., by the field name plus the subfield path.
/// fieldTypes[i] is the data type of fieldNames[i], it is used to verify the subfield paths.
/// Throws an InvalidConfigParameter for a malformed entry, an entry that names no (sub)field of the output schema, or an ambiguous entry.
[[nodiscard]] inline std::unordered_map<Record::RecordFieldIdentifier, std::string> parseValueSerializerOverrides(
    const std::string& overrides, const std::vector<Record::RecordFieldIdentifier>& fieldNames, const std::vector<DataType>& fieldTypes)
{
    PRECONDITION(
        fieldNames.size() == fieldTypes.size(),
        "No. fields ({}) must be equal to no. data types ({})",
        fieldNames.size(),
        fieldTypes.size());
    std::unordered_map<Record::RecordFieldIdentifier, std::string> serializerTypes;
    /// Ignore the commas within quoted field names.
    for (const auto& entry : splitOnMultipleDelimiters(overrides, {','}, {'"'}))
    {
        const auto separator = entry.find(':');
        if (separator == std::string_view::npos)
        {
            throw InvalidConfigParameter(
                "VALUE_SERIALIZERS entry '{}' is not of the form [FIELD-NAME]:[SERIALIZER-KEY]", escapeSpecialCharacters(entry));
        }
        const auto configuredName = QualifiedIdentifier::tryParse(trimWhiteSpaces(entry.substr(0, separator)));
        if (not configuredName.has_value())
        {
            throw InvalidConfigParameter(
                "VALUE_SERIALIZERS entry '{}' does not start with a valid field name: {}",
                escapeSpecialCharacters(entry),
                configuredName.error().what());
        }
        /// The configured name is a field name, optionally followed by a path of subfields if the field type is a STRUCT:
        /// [FIELD-NAME].[SUBFIELD].[SUBFIELD]...
        /// As field names may be qualified themselves, every field whose name is a prefix of the configured name is a candidate and we
        /// might find ambiguous identifiers in the mapping. In this case, we need to throw an error.
        const std::span<const Identifier> configuredParts{configuredName->begin(), configuredName->end()};
        size_t numberOfMatches = 0;
        std::vector<std::string> subfieldErrors;
        for (const auto& [fieldName, fieldType] : std::views::zip(fieldNames, fieldTypes))
        {
            if (fieldName.size() > configuredParts.size() or not std::ranges::equal(fieldName, configuredParts.first(fieldName.size())))
            {
                continue;
            }
            if (const auto resolved = detail::resolveSubfieldPath(fieldType, configuredParts.subspan(fieldName.size()));
                resolved.has_value())
            {
                ++numberOfMatches;
            }
            else
            {
                subfieldErrors.push_back(fmt::format("field '{}': {}", fieldName, resolved.error()));
            }
        }
        /// Ignoring an entry that names no (sub)field of the output schema would hide a typo until someone wonders why the configured
        /// serializer never ran.
        if (numberOfMatches == 0 and not subfieldErrors.empty())
        {
            throw InvalidConfigParameter(
                "VALUE_SERIALIZERS configures a serializer for '{}', which names no subfield of the output schema: {}",
                configuredName.value(),
                fmt::join(subfieldErrors, "; "));
        }
        if (numberOfMatches == 0)
        {
            throw InvalidConfigParameter(
                "VALUE_SERIALIZERS configures a serializer for the field '{}', which is not part of the output schema. Known fields: {}",
                configuredName.value(),
                fmt::join(fieldNames, ", "));
        }
        if (numberOfMatches > 1)
        {
            throw InvalidConfigParameter(
                "VALUE_SERIALIZERS entry '{}' is ambiguous, it names {} (sub)fields of the output schema",
                escapeSpecialCharacters(entry),
                numberOfMatches);
        }
        serializerTypes[configuredName.value()] = std::string{trimWhiteSpaces(entry.substr(separator + 1))};
    }
    return serializerTypes;
}

/// Fetches ValueSerializer from Registry
inline std::unique_ptr<ValueSerializer> provideValueSerializer(const std::string& serializerType, const ValueSerializerConfig& config)
{
    const ValueSerializerRegistryArguments arguments{.quoted = config.quoted};
    if (const auto serializerFactory = ValueSerializerRegistry::instance().find(serializerType))
    {
        return (*serializerFactory)(arguments);
    }
    throw UnknownValueSerializerType("Unknown Value Serializer: {}", serializerType);
}
}
