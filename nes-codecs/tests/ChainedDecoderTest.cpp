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


#include <algorithm>
#include <cctype>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include <Codecs/ChainedDecoder.hpp>
#include <Codecs/Decoder.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <DecoderTestUtil.hpp>

namespace NES
{
namespace
{
/// Appends its tag to every input, so the output shows which decoders a buffer passed, and in which order.
/// At the end of the stream, it emits its tag in upper case: `x` passes `a` and `b` as `xab`, and the flush of `a` passes `b` as `Ab`.
class TaggingDecoder final : public Decoder
{
public:
    explicit TaggingDecoder(const char tag) : tag(tag) { }

    void decode(const TupleBuffer& encoded, DecoderContext& context) override
    {
        const auto input = encoded.getAvailableMemoryArea<std::byte>().first(encoded.getNumberOfTuples());
        auto decoded = context.allocateBuffer();
        const auto output = decoded.getAvailableMemoryArea<std::byte>();
        std::ranges::copy(input, output.begin());
        output[input.size()] = static_cast<std::byte>(tag);
        decoded.setNumberOfTuples(input.size() + 1);
        context.emit(std::move(decoded));
    }

    void flush(DecoderContext& context) override
    {
        auto decoded = context.allocateBuffer();
        decoded.getAvailableMemoryArea<char>()[0] = static_cast<char>(std::toupper(tag));
        decoded.setNumberOfTuples(1);
        context.emit(std::move(decoded));
    }

private:
    char tag;
};

/// Decodes the text one character per buffer and returns all output in stream order.
std::string decode(Decoder& decoder, std::string_view text)
{
    const auto* bytes = reinterpret_cast<const std::byte*>(text.data()); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    const auto decoded = DecoderTest::decodeInChunks(decoder, {bytes, text.size()}, 1);
    return {reinterpret_cast<const char*>(decoded.data()), decoded.size()}; /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}
}

class ChainedDecoderTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("ChainedDecoderTest.log", LogLevel::LOG_DEBUG); }
};

/// `x` and `y` pass both decoders; then the flush of the first passes the second before the second is flushed.
TEST_F(ChainedDecoderTest, SecondDecoderReadsTheOutputOfTheFirst)
{
    ChainedDecoder chain{std::make_unique<TaggingDecoder>('a'), std::make_unique<TaggingDecoder>('b')};
    EXPECT_EQ(decode(chain, "xy"), "xabyabAbB");
}

/// A chain is a decoder, so a chain of three decoders is a chain of a chain and a decoder.
TEST_F(ChainedDecoderTest, ChainsNest)
{
    ChainedDecoder chain{
        std::make_unique<ChainedDecoder>(std::make_unique<TaggingDecoder>('a'), std::make_unique<TaggingDecoder>('b')),
        std::make_unique<TaggingDecoder>('c')};
    EXPECT_EQ(decode(chain, "x"), "xabcAbcBcC");
}

}
