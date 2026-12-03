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

#include <cstddef>
#include <span>
#include <vector>

#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <DecoderTestUtil.hpp>
#include <ErrorHandling.hpp>
#include <LZ4Decoder.hpp>
#include <lz4frame.h>

namespace NES
{
namespace
{
/// The one-shot API of the library, which shares no code path with the streaming decoder.
/// The checksums let the decoder detect damage that still parses as a frame.
std::vector<std::byte> compress(std::span<const std::byte> input)
{
    LZ4F_preferences_t preferences{};
    preferences.frameInfo.contentChecksumFlag = LZ4F_contentChecksumEnabled;
    preferences.frameInfo.blockChecksumFlag = LZ4F_blockChecksumEnabled;
    std::vector<std::byte> compressed(LZ4F_compressFrameBound(input.size(), &preferences));
    const auto size = LZ4F_compressFrame(compressed.data(), compressed.size(), input.data(), input.size(), &preferences);
    EXPECT_EQ(LZ4F_isError(size), 0U) << LZ4F_getErrorName(size);
    compressed.resize(size);
    return compressed;
}
}

class LZ4DecoderTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("LZ4DecoderTest.log", LogLevel::LOG_DEBUG); }
};

TEST_F(LZ4DecoderTest, DecodesInputSplitAtAnyPosition)
{
    const auto input = DecoderTest::csvRows(5000);
    const auto compressed = compress(input);
    for (const size_t chunkSize : {size_t{1}, size_t{7}, size_t{DecoderTest::BUFFER_SIZE}})
    {
        LZ4Decoder decoder;
        EXPECT_EQ(DecoderTest::decodeInChunks(decoder, compressed, chunkSize), input) << "chunk size " << chunkSize;
    }
}

TEST_F(LZ4DecoderTest, DecodesFramesThatFollowEachOther)
{
    const auto first = DecoderTest::csvRows(100);
    const auto second = DecoderTest::csvRows(3000);
    auto compressed = compress(first);
    const auto secondFrame = compress(second);
    compressed.insert(compressed.end(), secondFrame.begin(), secondFrame.end());

    auto expected = first;
    expected.insert(expected.end(), second.begin(), second.end());
    LZ4Decoder decoder;
    EXPECT_EQ(DecoderTest::decodeInChunks(decoder, compressed, 100), expected);
}

TEST_F(LZ4DecoderTest, EmptyStreamDecodesToNothing)
{
    LZ4Decoder decoder;
    EXPECT_TRUE(DecoderTest::decodeInChunks(decoder, {}, 1).empty());
}

TEST_F(LZ4DecoderTest, TruncatedStreamFailsAtTheEnd)
{
    const auto compressed = compress(DecoderTest::csvRows(5000));
    LZ4Decoder decoder;
    ASSERT_EXCEPTION_ERRORCODE(
        DecoderTest::decodeInChunks(decoder, std::span{compressed}.first(compressed.size() / 2), 64), ErrorCode::CannotDecodeSourceData);
}

TEST_F(LZ4DecoderTest, DamagedStreamFails)
{
    auto compressed = compress(DecoderTest::csvRows(100));
    compressed[compressed.size() / 2] ^= std::byte{0xFF};
    LZ4Decoder decoder;
    ASSERT_EXCEPTION_ERRORCODE(DecoderTest::decodeInChunks(decoder, compressed, 64), ErrorCode::CannotDecodeSourceData);
}

}
