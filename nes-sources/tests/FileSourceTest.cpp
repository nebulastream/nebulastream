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

#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/FileSourceConfig.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Files.hpp>
#include <Util/Reflection.hpp>
#include <gtest/gtest.h>
#include <FileSource.hpp>
#include <scope_guard.hpp>

namespace NES
{
namespace
{

struct LegacyFileSourceConfig
{
    std::filesystem::path filePath;
};

TEST(FileSourceTest, LegacyConfigDefaultsToUnknown)
{
    const ReflectionContext context;
    const LegacyFileSourceConfig legacy{.filePath = "/dev/null"};
    const auto config = context.unreflect<FileSourceConfig>(context.reflect(legacy));
    EXPECT_EQ(config.filePath, legacy.filePath);
    EXPECT_EQ(config.getBoundedness(), SourceBoundedness::Unknown);
    EXPECT_FALSE(config.refreshable);
}

TEST(FileSourceTest, BoundedConfigRoundTrips)
{
    const ReflectionContext context;
    const FileSourceConfig config{.filePath = "lookup.csv", .bounded = true, .refreshable = true};
    const auto roundTripped = context.unreflect<FileSourceConfig>(context.reflect(config));
    EXPECT_EQ(roundTripped.filePath, config.filePath);
    EXPECT_TRUE(roundTripped.refreshable);
    EXPECT_EQ(roundTripped.getBoundedness(), SourceBoundedness::Bounded);
}

TEST(FileSourceTest, LegacySnapshotConfigRetainsBoundedness)
{
    struct LegacySnapshotConfig
    {
        std::filesystem::path filePath;
        bool snapshot;
    };

    const ReflectionContext context;
    const LegacySnapshotConfig legacy{.filePath = "lookup.csv", .snapshot = true};
    const auto config = context.unreflect<FileSourceConfig>(context.reflect(legacy));
    EXPECT_EQ(config.filePath, legacy.filePath);
    EXPECT_EQ(config.getBoundedness(), SourceBoundedness::Bounded);
    EXPECT_FALSE(config.refreshable);
}

TEST(FileSourceTest, BoundedFileReadsUntilEof)
{
    constexpr uint32_t bufferSize = 128;
    constexpr uint32_t totalMemory = 2048;
    const auto bufferManager
        = BufferManager::create(totalMemory, 0.5, BufferAlignment{64}, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    auto [output, path] = createUniqueFile("file-source-bounded", ".csv");
    SCOPE_EXIT
    {
        std::error_code error;
        std::filesystem::remove(path, error);
    };

    constexpr std::string_view initialContent = "1,2,3\n";
    output << initialContent;
    output.close();
    ASSERT_TRUE(output);

    FileSource source{FileSourceConfig{.filePath = path, .bounded = true}};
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
