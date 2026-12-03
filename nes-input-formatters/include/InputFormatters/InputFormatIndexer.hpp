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

#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <magic_enum/magic_enum.hpp>

#include <DataTypes/DataType.hpp>
#include <Interface/Record.hpp>
#include <Types/NESType.hpp>
#include <ErrorHandling.hpp>
#include <RawBufferIndex.hpp>
#include <ValueDeserializerTypeTraits.hpp>

namespace NES
{

/// Implements format-specific (CSV, JSON, XML, etc.) indexing of raw buffers.
/// The InputFormatIndexerTask uses the InputFormatIndexer to determine byte offsets of all fields of a given tuple and all tuples of a given buffer.
/// The offsets allow the InputFormatIndexerTask to parse only the fields that it needs to for the particular query.
/// @Note All InputFormatIndexer implementations must be thread-safe. NebulaStream's query engine concurrently executes InputFormatIndexerTasks.
///       Thus, the InputFormatIndexerTask calls the interface functions of the InputFormatIndexer concurrently.
class InputFormatIndexer
{
public:
    explicit InputFormatIndexer() = default;
    virtual ~InputFormatIndexer() = default;

    [[nodiscard]] virtual std::unique_ptr<RawBufferIndex> indexRawBuffer(std::string_view rawBuffer) const = 0;

    [[nodiscard]] virtual std::string_view getTupleDelimitingBytes() const = 0;
    [[nodiscard]] virtual std::string_view getFieldDelimitingBytes() const = 0;
    [[nodiscard]] virtual const std::vector<std::string>& getNullValues() const = 0;

    /// Get the deserializer type for a specific field using its `NESType`.
    /// Resolution order: per-field override -> format-specific trait hook -> `DefaultValueDeserializerTypeTrait`.
    [[nodiscard]] std::string
    getDeserializerType(const Record::RecordFieldIdentifier& fieldName, const NESType& nesType) const
    {
        if (const auto it = fieldDeserializerTypes.find(fieldName); it != fieldDeserializerTypes.end())
        {
            return it->second;
        }
        if (auto formatSpecific = tryResolveFormatSpecificDeserializerType(nesType); formatSpecific.has_value())
        {
            return std::move(*formatSpecific);
        }
        ensureDefaultValueDeserializerTypeTraitsRegistered();
        if (const auto* defaultTrait = nesType.tryGetTypeTrait<DefaultValueDeserializerTypeTrait>())
        {
            return defaultTrait->deserializerKey;
        }
        throw UnknownValueDeserializerType("No ValueDeserializer configured for field '{}' of type '{}'", fieldName, nesType);
    }

    /// Legacy overload delegating through `DataType::toNESType()`.
    [[nodiscard]] std::string
    getDeserializerType(const Record::RecordFieldIdentifier& fieldName, const DataType::Type& dataType) const
    {
        return getDeserializerType(fieldName, DataType{dataType, DataType::NULLABLE::NOT_NULLABLE}.toNESType());
    }

    friend std::ostream& operator<<(std::ostream& out, const InputFormatIndexer& indexer);

protected:
    /// Format-specific hook for indexers (e.g. JSON) whose types require specialized deserializers.
    /// Returns `std::nullopt` to fall back to `DefaultValueDeserializerTypeTrait`.
    [[nodiscard]] virtual std::optional<std::string> tryResolveFormatSpecificDeserializerType(const NESType&) const
    {
        return std::nullopt;
    }

    /// Implemented by children of InputFormatIndexer. Called by '<<'. Allows to use '<<' on abstract InputFormatIndexer.
    [[nodiscard]] virtual std::ostream& toString(std::ostream& str) const = 0;
    /// Stores the deserializer type that the user configured for a specific field. Takes precedence over the datatype default.
    std::unordered_map<Record::RecordFieldIdentifier, std::string> fieldDeserializerTypes;
};
}
