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
#include <memory>
#include <span>
#include <string_view>
#include <vector>

/// For ZSTD_writeSkippableFrame.
#define ZSTD_STATIC_LINKING_ONLY /// NOLINT(cppcoreguidelines-macro-usage)
#include <zstd.h>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <DecoderTestUtil.hpp>
#include <ErrorHandling.hpp>
#include <ZstdDecoder.hpp>

namespace NES
{
namespace
{
/// The one-shot API of the library, which shares no code path with the streaming decoder.
/// The checksum lets the decoder detect damage that still parses as a frame.
std::vector<std::byte> compress(std::span<const std::byte> input)
{
    const std::unique_ptr<ZSTD_CCtx, decltype(&ZSTD_freeCCtx)> context{ZSTD_createCCtx(), &ZSTD_freeCCtx};
    EXPECT_EQ(ZSTD_isError(ZSTD_CCtx_setParameter(context.get(), ZSTD_c_checksumFlag, 1)), 0U);
    std::vector<std::byte> compressed(ZSTD_compressBound(input.size()));
    const auto size = ZSTD_compress2(context.get(), compressed.data(), compressed.size(), input.data(), input.size());
    EXPECT_EQ(ZSTD_isError(size), 0U) << ZSTD_getErrorName(size);
    compressed.resize(size);
    return compressed;
}
}

class ZstdDecoderTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("ZstdDecoderTest.log", LogLevel::LOG_DEBUG); }
};

TEST_F(ZstdDecoderTest, DecodesInputSplitAtAnyPosition)
{
    const auto input = DecoderTest::csvRows(5000);
    const auto compressed = compress(input);
    for (const size_t chunkSize : {size_t{1}, size_t{7}, size_t{DecoderTest::BUFFER_SIZE}})
    {
        ZstdDecoder decoder;
        EXPECT_EQ(DecoderTest::decodeInChunks(decoder, compressed, chunkSize), input) << "chunk size " << chunkSize;
    }
}

TEST_F(ZstdDecoderTest, DecodesFramesThatFollowEachOther)
{
    const auto first = DecoderTest::csvRows(100);
    const auto second = DecoderTest::csvRows(3000);
    auto compressed = compress(first);
    const auto secondFrame = compress(second);
    compressed.insert(compressed.end(), secondFrame.begin(), secondFrame.end());

    auto expected = first;
    expected.insert(expected.end(), second.begin(), second.end());
    ZstdDecoder decoder;
    EXPECT_EQ(DecoderTest::decodeInChunks(decoder, compressed, 100), expected);
}

TEST_F(ZstdDecoderTest, EmptyStreamDecodesToNothing)
{
    ZstdDecoder decoder;
    EXPECT_TRUE(DecoderTest::decodeInChunks(decoder, {}, 1).empty());
}

TEST_F(ZstdDecoderTest, TruncatedStreamFailsAtTheEnd)
{
    const auto compressed = compress(DecoderTest::csvRows(5000));
    ZstdDecoder decoder;
    ASSERT_EXCEPTION_ERRORCODE(
        DecoderTest::decodeInChunks(decoder, std::span{compressed}.first(compressed.size() / 2), 64), ErrorCode::CannotDecodeSourceData);
}

TEST_F(ZstdDecoderTest, DamagedStreamFails)
{
    auto compressed = compress(DecoderTest::csvRows(100));
    compressed[compressed.size() / 2] ^= std::byte{0xFF};
    ZstdDecoder decoder;
    ASSERT_EXCEPTION_ERRORCODE(DecoderTest::decodeInChunks(decoder, compressed, 64), ErrorCode::CannotDecodeSourceData);
}

/// A producer may put metadata into a skippable frame, which decodes to nothing.
TEST_F(ZstdDecoderTest, SkipsSkippableFrames)
{
    constexpr std::string_view metadata = "metadata";
    std::vector<std::byte> stream(ZSTD_SKIPPABLEHEADERSIZE + metadata.size());
    const auto size = ZSTD_writeSkippableFrame(stream.data(), stream.size(), metadata.data(), metadata.size(), 0);
    ASSERT_EQ(ZSTD_isError(size), 0U) << ZSTD_getErrorName(size);
    stream.resize(size);
    const auto input = DecoderTest::csvRows(100);
    const auto compressed = compress(input);
    stream.insert(stream.end(), compressed.begin(), compressed.end());

    ZstdDecoder decoder;
    EXPECT_EQ(DecoderTest::decodeInChunks(decoder, stream, 5), input);
}

}
