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
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <string>
#include <unordered_map>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <OutputFormatters/ValueSerializerTypeTraits.hpp>
#include <Types/NESType.hpp>
#include <magic_enum/magic_enum.hpp>

#include <Runtime/AbstractBufferProvider.hpp>
#include <fmt/base.h>
#include <fmt/ostream.h>
#include <ErrorHandling.hpp>
#include <val_arith.hpp>
#include <val_concepts.hpp>
#include <val_ptr.hpp>

namespace NES
{

/// The output formatter is responsible for converting a Record into a string of a given Output Format like CSV or JSON
/// Output formatters are stateless, meaning that they must be able to produce valid output in a streaming fashion.
/// Output formatters are used by the OutputFormatterBufferRef during the last emit before a sink.
class OutputFormatter
{
public:
    explicit OutputFormatter(const std::vector<Record::RecordFieldIdentifier>& fieldNames) : fieldNames(fieldNames)
    {
        INVARIANT(!fieldNames.empty(), "Schema is not allowed to have 0 fields");
    }

    virtual ~OutputFormatter() noexcept = default;

    /// Format the field's contents into a string and write the string bytes into the field pointer address.
    /// If the formatted value does not fit into the record buffer, child buffers will be allocated to write the value into.
    /// The main buffer's space will always be utilized completely before writing in a child.
    /// Returns the number of bytes written into the record buffer (excluding the bytes written into the children).
    [[nodiscard]] virtual nautilus::val<uint64_t> writeFormattedValue(
        const VarVal& value,
        const DataType& fieldType,
        uint64_t fieldIndex,
        const nautilus::val<int8_t*>& fieldPointer,
        const nautilus::val<uint64_t>& remainingSize,
        const RecordBuffer& recordBuffer,
        const nautilus::val<AbstractBufferProvider*>& bufferProvider) const = 0;

    virtual std::ostream& toString(std::ostream&) const = 0;

    friend std::ostream& operator<<(std::ostream& os, const OutputFormatter& obj);

    /// Get the serializer type for a specific field using its `NESType`.
    /// Resolution order: per-field override -> format-specific trait hook -> `DefaultValueSerializerTypeTrait`.
    [[nodiscard]] std::string
    getSerializerType(const Record::RecordFieldIdentifier& fieldName, const NESType& nesType) const
    {
        if (const auto it = fieldSerializerTypes.find(fieldName); it != fieldSerializerTypes.end())
        {
            return it->second;
        }
        if (auto formatSpecific = tryResolveFormatSpecificSerializerType(nesType); formatSpecific.has_value())
        {
            return std::move(*formatSpecific);
        }
        ensureDefaultValueSerializerTypeTraitsRegistered();
        if (const auto* defaultTrait = nesType.tryGetTypeTrait<DefaultValueSerializerTypeTrait>())
        {
            return defaultTrait->serializerKey;
        }
        throw UnknownValueSerializerType("No ValueSerializer configured for field '{}' of type '{}'.", fieldName, nesType);
    }

    /// Legacy overload delegating through `DataType::toNESType()`.
    [[nodiscard]] std::string
    getSerializerType(const Record::RecordFieldIdentifier& fieldName, const DataType::Type& dataType) const
    {
        return getSerializerType(fieldName, DataType{dataType, DataType::NULLABLE::NOT_NULLABLE}.toNESType());
    }

protected:
    /// Format-specific hook for formatters (e.g. JSON) whose types require specialized serializers.
    /// Returns `std::nullopt` to fall back to `DefaultValueSerializerTypeTrait`.
    [[nodiscard]] virtual std::optional<std::string> tryResolveFormatSpecificSerializerType(const NESType&) const
    {
        return std::nullopt;
    }

    /// Identifiers of the fields of the output schema
    std::vector<Record::RecordFieldIdentifier> fieldNames;
    /// Stores the serializer type that the user configured for a specific field. Takes precedence over the datatype default.
    std::unordered_map<Record::RecordFieldIdentifier, std::string> fieldSerializerTypes;
};

}

template <std::derived_from<NES::OutputFormatter> OutputFormatter>
struct fmt::formatter<OutputFormatter> : fmt::ostream_formatter
{
};
