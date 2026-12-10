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

#include <SIMDJSONInputFormatIndexer.hpp>

#include <algorithm>
#include <expected>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <simdjson.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Strings.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <RawBufferIndex.hpp>
#include <RawTupleBuffer.hpp>
#include <SIMDJSONRawBufferIndex.hpp>

namespace NES
{

std::unique_ptr<RawBufferIndex> SIMDJSONInputFormatIndexer::indexRawBuffer(const std::string_view rawBuffer) const
{
    auto rawBufferIndex = std::make_unique<SIMDJSONRawBufferIndex>();

    const auto offsetOfFirstTuple = static_cast<FieldIndex>(rawBuffer.find(TUPLE_DELIMITER));

    /// If the buffer does not contain a delimiter, set the 'offsetOfFirstTuple' to a value larger than the buffer size to tell
    /// the InputFormatter that there was no tuple delimiter in the buffer and return
    if (offsetOfFirstTuple == static_cast<FieldIndex>(std::string::npos))
    {
        rawBufferIndex->markNoTupleDelimiters();
        return rawBufferIndex;
    }

    const auto numberOfIndexableBytes = rawBuffer.size() > simdjson::SIMDJSON_PADDING ? rawBuffer.size() - simdjson::SIMDJSON_PADDING : 0;
    const auto indexableRawBuffer = rawBuffer.substr(0, numberOfIndexableBytes);
    auto offsetOfLastIndexedTuple = offsetOfFirstTuple;
    if (offsetOfFirstTuple < indexableRawBuffer.size())
    {
        const auto jsonSV = indexableRawBuffer.substr(offsetOfFirstTuple + DELIMITER_SIZE);
        const auto [isNoTuple, truncatedBytes] = rawBufferIndex->indexJSON(jsonSV);
        if (not isNoTuple)
        {
            offsetOfLastIndexedTuple
                = static_cast<FieldIndex>(indexableRawBuffer.size() - truncatedBytes - this->getTupleDelimitingBytes().size());
        }
    }

    const auto offsetOfLastTuple = static_cast<FieldIndex>(rawBuffer.rfind(TUPLE_DELIMITER));
    if (offsetOfLastTuple > offsetOfLastIndexedTuple)
    {
        const auto startOfExtraJSON = offsetOfLastIndexedTuple + DELIMITER_SIZE;
        rawBufferIndex->indexExtraJSON(
            rawBuffer.substr(startOfExtraJSON, offsetOfLastTuple - startOfExtraJSON + DELIMITER_SIZE),
            simdjson::ondemand::DEFAULT_BATCH_SIZE);
    }

    rawBufferIndex->markWithTupleDelimiters(offsetOfFirstTuple, std::max(offsetOfLastIndexedTuple, offsetOfLastTuple));
    return rawBufferIndex;
}

TupleStartIndex SIMDJSONInputFormatIndexer::indexFromTupleStart(const std::string_view bytes) const
{
    auto rawBufferIndex = std::make_unique<SIMDJSONRawBufferIndex>();
    const auto offsetOfLastTupleDelimiter = bytes.rfind(TUPLE_DELIMITER);
    if (offsetOfLastTupleDelimiter == std::string_view::npos)
    {
        rawBufferIndex->markNoTupleDelimiters();
        return {.rawBufferIndex = std::move(rawBufferIndex), .sizeOfCompleteTuples = 0};
    }
    /// The complete tuples end with the last tuple delimiter. The index copies them into padded memory, as simdjson reads past their end.
    const auto completeTuples = bytes.substr(0, offsetOfLastTupleDelimiter + DELIMITER_SIZE);
    rawBufferIndex->indexExtraJSON(completeTuples, simdjson::ondemand::DEFAULT_BATCH_SIZE);
    rawBufferIndex->markWithTupleDelimiters(0, static_cast<FieldIndex>(offsetOfLastTupleDelimiter));
    return {.rawBufferIndex = std::move(rawBufferIndex), .sizeOfCompleteTuples = completeTuples.size()};
}

std::ostream& SIMDJSONInputFormatIndexer::toString(std::ostream& str) const
{
    return str << fmt::format("SIMDJSONInputFormatIndexer(tupleDelimiter: {})", SIMDJSONInputFormatIndexer::TUPLE_DELIMITER);
}

namespace
{

/// Config fields of the JSON input formatter, shared by getConfigSchema (declaration) and
/// SIMDJSONInputFormatterConfig::fromConfig (typed extraction).
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<char> TUPLE_DELIMITER_FIELD{
    Identifier::parse("TUPLE_DELIMITER"),
    R"(A single byte delimiter to separate tuples. You can use \ to write out for example \n or \t .)",
    /// Single-byte delimiter parameter; unescapes textual escape sequences such as "\n" or "\t" first.
    [](const ConfigLiteral& literal)
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](const std::string& value) -> std::expected<char, Exception>
                {
                    const auto unescaped = unescapeSpecialCharacters(value);
                    if (unescaped.size() != 1)
                    {
                        return std::unexpected{InvalidConfigParameter("Expected a single (possibly escaped) character, got {}", value)};
                    }
                    return unescaped.front();
                });
    },
    '\n',
    "\\n"};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> SIMDJSONInputFormatIndexer::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("JSON_INPUT_FORMATTER"), TUPLE_DELIMITER_FIELD, InputFormatterDescriptor::VALUE_DESERIALIZERS);
}

std::expected<SIMDJSONInputFormatterConfig, Exception> SIMDJSONInputFormatterConfig::fromConfig(const InstantiatedConfig& config)
{
    return SIMDJSONInputFormatterConfig{
        .tupleDelimiter = config.get(TUPLE_DELIMITER_FIELD),
        .valueDeserializers = config.get(InputFormatterDescriptor::VALUE_DESERIALIZERS)};
}
}
