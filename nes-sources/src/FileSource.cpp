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

#include <FileSource.hpp>

#include <cstddef>
#include <expected>
#include <filesystem>
#include <format>
#include <fstream>
#include <ios>
#include <istream>
#include <memory>
#include <ostream>
#include <stop_token>
#include <string>
#include <variant>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/FileSourceConfig.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Files.hpp>
#include <Util/Reflection.hpp>
#include <Util/Variant.hpp>
#include <rfl/Generic.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::filesystem::path> FILE_PATH{
    Identifier::parse("FILE_PATH"),
    "Path to the file to be read",
    [](const ConfigLiteral& literal)
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .transform([](const auto& val) { return std::filesystem::path{val}; });
    }};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> FileSource::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("FILE_SOURCE"), FILE_PATH);
}

std::expected<FileSourceConfig, Exception> FileSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    const auto bounded = config.get(SourceDescriptor::BOUNDEDNESS) == SourceBoundedness::Bounded;
    const auto refreshable = config.get(SourceDescriptor::REFRESHABLE);
    if (refreshable && !bounded)
    {
        return std::unexpected{InvalidConfigParameter("SOURCE.REFRESHABLE requires SOURCE.BOUNDEDNESS = BOUNDED")};
    }
    return FileSourceConfig{.filePath = config.get(FILE_PATH), .bounded = bounded, .refreshable = refreshable};
}

FileSourceConfig Unreflector<FileSourceConfig>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    const auto* fields = std::get_if<rfl::Generic::Object>(&data->variant());
    if (fields == nullptr)
    {
        throw CannotDeserialize("Expected an object for FileSourceConfig");
    }

    const auto path = fields->get("filePath");
    if (!path)
    {
        throw CannotDeserialize("Missing field 'filePath' for FileSourceConfig");
    }
    auto bounded = fields->get("bounded");
    if (!bounded)
    {
        bounded = fields->get("snapshot");
    }
    const auto refreshable = fields->get("refreshable");
    return FileSourceConfig{
        .filePath = context.unreflect<std::filesystem::path>(Reflected{path.value()}),
        .bounded = bounded.has_value() && context.unreflect<bool>(Reflected{bounded.value()}),
        .refreshable = refreshable.has_value() && context.unreflect<bool>(Reflected{refreshable.value()})};
}

FileSource::FileSource(const FileSourceConfig& config) : filePath(config.filePath)
{
}

void FileSource::open(std::shared_ptr<AbstractBufferProvider>)
{
    this->inputFile = std::ifstream(this->filePath, std::ios::binary);
    if (not this->inputFile)
    {
        throw CannotOpenSource("could not open {}: {}", this->filePath, getErrorMessageFromERRNO());
    }
}

void FileSource::close()
{
    inputFile.close();
}

Source::FillTupleBufferResult FileSource::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token&)
{
    inputFile.read(
        tupleBuffer.getAvailableMemoryArea<std::istream::char_type>().data(), static_cast<std::streamsize>(tupleBuffer.getBufferSize()));
    const auto numBytesRead = static_cast<size_t>(inputFile.gcount());
    this->totalNumBytesRead += numBytesRead;
    if (numBytesRead == 0)
    {
        return FillTupleBufferResult::eos();
    }
    return FillTupleBufferResult::withBytes(numBytesRead);
}

std::ostream& FileSource::toString(std::ostream& str) const
{
    str << std::format("\nFileSource(filepath: {}, totalNumBytesRead: {})", this->filePath, this->totalNumBytesRead.load());
    return str;
}

}
