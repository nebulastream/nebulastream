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
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <magic_enum/magic_enum.hpp>

#include <DataTypes/DataType.hpp>
#include <Interface/Record.hpp>
#include <Util/Logger/Formatter.hpp>
#include <ErrorHandling.hpp>
#include <RawBufferIndex.hpp>

namespace NES
{

/// Implements format-specific (CSV, JSON, XML, etc.) indexing of raw buffers.
/// The InputFormatIndexerTask uses the InputFormatIndexer to determine byte offsets of all fields of a given tuple and all tuples of a given buffer.
/// The offsets allow the InputFormatIndexerTask to parse only the fields that it needs to for the particular query.
/// @Note All InputFormatIndexer implementations must be thread-safe. NebulaStream's query engine concurrently executes InputFormatIndexerTasks.
///       Thus, the InputFormatIndexerTask calls the interface functions of the InputFormatIndexer concurrently.
///
/// A source formats its buffers in parallel only if its format can find where a tuple starts in bytes that begin anywhere in the stream.
/// That holds if the tuple delimiter never occurs inside a tuple, which is not true of CSV with line breaks in quoted fields.
/// Each indexer states it in a static function of its config, because a source decides its execution before its schema is known.
class InputFormatIndexer
{
public:
    explicit InputFormatIndexer() = default;
    virtual ~InputFormatIndexer() = default;

    /// Indexes the tuples of `bytes` from `tupleStart` on, which is where a tuple starts.
    /// The tuple delimiter before `tupleStart` is part of `bytes`: the parallel path finds one, the sequential path writes one in front.
    /// The index ends with the last tuple that `bytes` complete, and the delimiter after that tuple is its last tuple delimiter.
    /// The bytes after it begin a tuple that later bytes of the stream complete.
    /// For CSV, `indexTuples("\n1,2\n3,4\n5,", 1)` indexes `1,2` and `3,4`, and `5,` remains.
    [[nodiscard]] virtual std::unique_ptr<RawBufferIndex> indexTuples(std::string_view bytes, FieldIndex tupleStart) const = 0;

    [[nodiscard]] virtual std::string_view getTupleDelimitingBytes() const = 0;
    [[nodiscard]] virtual std::string_view getFieldDelimitingBytes() const = 0;
    [[nodiscard]] virtual const std::vector<std::string>& getNullValues() const = 0;

    /// Get the deserializer type for a specific field. The datatype of the field determines the default, which the user may
    /// override for this particular field.
    [[nodiscard]] const std::string&
    getDeserializerType(const Record::RecordFieldIdentifier& fieldName, const DataType::Type& dataType) const
    {
        if (const auto it = fieldDeserializerTypes.find(fieldName); it != fieldDeserializerTypes.end())
        {
            return it->second;
        }
        if (const auto it = deserializerTypes.find(dataType); it != deserializerTypes.end())
        {
            return it->second;
        }
        throw UnknownValueDeserializerType("No ValueDeserializer configured for DataType {}", magic_enum::enum_name(dataType));
    }

    friend std::ostream& operator<<(std::ostream& out, const InputFormatIndexer& indexer);

protected:
    /// Implemented by children of InputFormatIndexer. Called by '<<'. Allows to use '<<' on abstract InputFormatIndexer.
    [[nodiscard]] virtual std::ostream& toString(std::ostream& str) const = 0;
    /// Stores the default deserializer type for each datatype.
    std::unordered_map<DataType::Type, std::string> deserializerTypes;
    /// Stores the deserializer type that the user configured for a specific field. Takes precedence over the datatype default.
    std::unordered_map<Record::RecordFieldIdentifier, std::string> fieldDeserializerTypes;
};
}

FMT_OSTREAM(NES::InputFormatIndexer);
