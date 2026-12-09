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

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <memory>
#include <string_view>
#include <system_error>
#include <tuple>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/FileSourceConfig.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Util/Files.hpp>
#include <gtest/gtest.h>
#include <ErrorHandling.hpp>
#include <FileSource.hpp>
#include <scope_guard.hpp>

namespace NES
{
namespace
{

TEST(SourceRefreshableConfigTest, RequiresBoundedness)
{
    const auto schema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("NATIVE")).value();
    const Schema<LiteralConfigValue, Ordered> values{
        LiteralConfigValue{QualifiedIdentifier::parse("FILE_SOURCE.FILE_PATH"), "/dev/null"},
        LiteralConfigValue{QualifiedIdentifier::parse("INPUT_FORMATTER.TYPE"), "NATIVE"},
        LiteralConfigValue{QualifiedIdentifier::parse("SOURCE.HOST"), "localhost"},
        LiteralConfigValue{QualifiedIdentifier::parse("SOURCE.REFRESHABLE"), true}};
    const auto result = schema.resolveConfigs(values);
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::InvalidConfigParameter);

    const auto withDefault = schema.withConfigDefaults(
        Schema<ConfigFieldDefault, Ordered>{ConfigFieldDefault{QualifiedIdentifier::parse("SOURCE.BOUNDEDNESS"), "BOUNDED"}});
    const auto boundedResult = withDefault.resolveConfigs(values);
    ASSERT_TRUE(boundedResult.has_value());
    EXPECT_TRUE(std::get<0>(boundedResult.value()).refreshable);
}

TEST(SourceRefreshableConfigTest, RejectsNonFileSources)
{
    const auto schema = SourceConfigSchema::create(Identifier::parse("Network"), Identifier::parse("NATIVE")).value();
    std::vector<LiteralConfigValue> values{
        LiteralConfigValue{QualifiedIdentifier::parse("NETWORK_SOURCE.CHANNEL"), "8b5b29c4-714f-4b77-9b7c-6d52941b3b40"},
        LiteralConfigValue{QualifiedIdentifier::parse("NETWORK_SOURCE.BIND"), "localhost:9090"},
        LiteralConfigValue{QualifiedIdentifier::parse("INPUT_FORMATTER.TYPE"), "NATIVE"},
        LiteralConfigValue{QualifiedIdentifier::parse("SOURCE.HOST"), "localhost"},
        LiteralConfigValue{QualifiedIdentifier::parse("SOURCE.BOUNDEDNESS"), "BOUNDED"}};
    const auto defaultResult = schema.resolveConfigs(Schema<LiteralConfigValue, Ordered>{values});
    ASSERT_TRUE(defaultResult.has_value());
    EXPECT_FALSE(std::get<0>(defaultResult.value()).refreshable);

    values.emplace_back(QualifiedIdentifier::parse("SOURCE.REFRESHABLE"), true);
    const auto result = schema.resolveConfigs(Schema<LiteralConfigValue, Ordered>{values});
    ASSERT_FALSE(result.has_value());
    EXPECT_EQ(result.error().code(), ErrorCode::InvalidConfigParameter);
}

TEST(FileSourceTest, ReadsUntilEof)
{
    constexpr uint32_t bufferSize = 128;
    constexpr uint32_t totalMemory = 2048;
    const auto bufferManager
        = BufferManager::create(totalMemory, 0.5, BufferAlignment{64}, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    auto [output, path] = createUniqueFile("file-source", ".csv");
    SCOPE_EXIT
    {
        std::error_code error;
        std::filesystem::remove(path, error);
    };

    constexpr std::string_view initialContent = "1,2,3\n";
    output << initialContent;
    output.close();
    ASSERT_TRUE(output);

    FileSource source{FileSourceConfig{.filePath = path}};
    source.open(bufferManager);
    std::ofstream append{path, std::ios::binary | std::ios::app};
    append << "4,5,6\n";
    append.close();
    ASSERT_TRUE(append);

    auto buffer = bufferManager->getBufferBlocking();
    const auto result = source.fillTupleBuffer(buffer, {});
    ASSERT_FALSE(result.isEoS());
    constexpr std::string_view expectedContent = "1,2,3\n4,5,6\n";
    ASSERT_EQ(result.getNumberOfBytes(), expectedContent.size());
    EXPECT_EQ(std::string_view(buffer.getAvailableMemoryArea<char>().data(), result.getNumberOfBytes()), expectedContent);
    EXPECT_TRUE(source.fillTupleBuffer(buffer, {}).isEoS());
    source.close();
}

}
}
