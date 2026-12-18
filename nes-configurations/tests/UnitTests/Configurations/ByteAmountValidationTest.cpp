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
#include <string>
#include <string_view>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Validation/ByteAmountValidation.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <gtest/gtest.h>
#include <yaml-cpp/yaml.h>

/// NOLINTBEGIN(readability-magic-numbers) -- byte-amount tests compare against literal byte counts throughout

namespace NES
{
namespace
{

void expectParses(
    const std::string& amount,
    const uint64_t expectedBytes,
    const ByteAmountValidation::DecimalUnits decimalUnits = ByteAmountValidation::DecimalUnits::REJECT_DECIMAL)
{
    const auto parsed = ByteAmountValidation{decimalUnits}.parse(std::string_view{amount});
    ASSERT_TRUE(parsed.has_value()) << "Expected \"" << amount << "\" to parse, but it was rejected";
    EXPECT_EQ(parsed.value(), expectedBytes) << "for input \"" << amount << "\"";
}

void expectRejects(
    const std::string& amount, const ByteAmountValidation::DecimalUnits decimalUnits = ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL)
{
    EXPECT_FALSE(ByteAmountValidation{decimalUnits}.parse(std::string_view{amount}).has_value())
        << "Expected \"" << amount << "\" to be rejected, but it parsed";
}

TEST(ByteAmountValidationTest, ParsesPlainByteCounts)
{
    expectParses("0", 0);
    expectParses("1", 1);
    expectParses("4096", 4096);
    expectParses("18446744073709551615", UINT64_MAX);
    expectParses("4096B", 4096);
}

TEST(ByteAmountValidationTest, ParsesBinaryUnits)
{
    expectParses("4KiB", 4096);
    expectParses("1MiB", 1ULL << 20U);
    expectParses("1GiB", 1ULL << 30U);
    expectParses("1TiB", 1ULL << 40U);
    expectParses("1PiB", 1ULL << 50U);
    expectParses("1EiB", 1ULL << 60U);
    expectParses("15EiB", 15ULL << 60U);
}

TEST(ByteAmountValidationTest, ParsesDecimalUnitsWhenAccepted)
{
    expectParses("4kB", 4000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1MB", 1'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1GB", 1'000'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1TB", 1'000'000'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1PB", 1'000'000'000'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1EB", 1'000'000'000'000'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("18EB", 18'000'000'000'000'000'000ULL, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
}

TEST(ByteAmountValidationTest, UnitMatchingIsCaseInsensitive)
{
    expectParses("4096b", 4096);
    expectParses("4kib", 4096);
    expectParses("4kb", 4000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("4kiB", 4096);
    expectParses("4KIB", 4096);
    expectParses("4kIB", 4096);
    expectParses("4KB", 4000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("4gB", 4'000'000'000, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("4giB", 4ULL << 30U);
}

TEST(ByteAmountValidationTest, RejectsUnitsWithoutTheByteUnit)
{
    /// The byte unit B is mandatory, so that a prefix alone cannot be mistaken for a complete unit
    expectRejects("4Ki");
    expectRejects("4k");
    expectRejects("1Gi");
    expectRejects("1.5Gi");
    expectRejects("4KiBb");
}

TEST(ByteAmountValidationTest, ParsesFractionalValues)
{
    expectParses("1.5GiB", 1'610'612'736);
    expectParses("0.5KiB", 512);
    expectParses("2.5kB", 2500, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses("1.1kB", 1100, ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL);
    expectParses(".5KiB", 512);
    /// Trailing zeros in the fraction carry no value
    expectParses("1.500GiB", 1'610'612'736);
    expectParses("2.0KiB", 2048);
}

TEST(ByteAmountValidationTest, RejectsNegativeAndSignedValues)
{
    expectRejects("-1");
    expectRejects("-4KiB");
    expectRejects("+4KiB");
}

TEST(ByteAmountValidationTest, RejectsOverflow)
{
    expectRejects("18446744073709551616"); /// UINT64_MAX + 1
    expectRejects("16EiB"); /// 2^64 bytes
    expectRejects("18.5EB");
    expectRejects("99999999999999999999999999");
}

TEST(ByteAmountValidationTest, RejectsNonIntegralResults)
{
    expectRejects("1.5"); /// 1.5 bytes
    expectRejects("1.5B");
    expectRejects("1.0000000001GiB");
    expectRejects("0.0001KiB");
}

TEST(ByteAmountValidationTest, RejectsGarbage)
{
    expectRejects("");
    expectRejects(" ");
    expectRejects("KiB"); /// bare unit
    expectRejects("B");
    expectRejects("abc");
    expectRejects("4XB");
    expectRejects("4KiBB");
    expectRejects("4 KiB");
    expectRejects(" 4KiB");
    expectRejects("4KiB ");
    expectRejects("1..5GiB");
    expectRejects("1.GiB");
    expectRejects("1.");
    expectRejects("0x10");
    expectRejects("4KiB5");
}

TEST(ByteAmountValidationTest, FormatsWithTheLargestExactBinaryUnit)
{
    EXPECT_EQ(formatByteAmount(0), "0");
    EXPECT_EQ(formatByteAmount(64), "64");
    EXPECT_EQ(formatByteAmount(1000), "1000");
    EXPECT_EQ(formatByteAmount(4096), "4KiB");
    EXPECT_EQ(formatByteAmount(6144), "6KiB");
    EXPECT_EQ(formatByteAmount(1ULL << 20U), "1MiB");
    EXPECT_EQ(formatByteAmount(805'306'368), "768MiB");
    EXPECT_EQ(formatByteAmount(1ULL << 60U), "1EiB");
    EXPECT_EQ(formatByteAmount(15ULL << 60U), "15EiB");
    for (const uint64_t bytes : {uint64_t{0}, uint64_t{64}, uint64_t{4096}, uint64_t{1'610'612'736}, uint64_t{15ULL << 60U}, UINT64_MAX})
    {
        EXPECT_EQ(
            ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(std::string_view{formatByteAmount(bytes)}),
            bytes)
            << "for " << bytes;
    }
}

TEST(ByteAmountValidationTest, NamesTheByteUnitWhenTheBIsMissing)
{
    const auto missingB = ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(std::string_view{"1Gi"});
    ASSERT_FALSE(missingB.has_value());
    EXPECT_TRUE(std::string_view{missingB.error().what()}.contains(R"(use "GiB" instead of "Gi")")) << missingB.error().what();
    const auto decimalPrefix = ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(std::string_view{"1G"});
    ASSERT_FALSE(decimalPrefix.has_value());
    EXPECT_TRUE(std::string_view{decimalPrefix.error().what()}.contains(R"(use "GiB" instead of "G")")) << decimalPrefix.error().what();
    const auto acceptedDecimalPrefix
        = ByteAmountValidation{ByteAmountValidation::DecimalUnits::ACCEPT_DECIMAL}.parse(std::string_view{"1G"});
    ASSERT_FALSE(acceptedDecimalPrefix.has_value());
    EXPECT_TRUE(std::string_view{acceptedDecimalPrefix.error().what()}.contains(R"(use "GB" instead of "G")"))
        << acceptedDecimalPrefix.error().what();
    const auto unknown = ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(std::string_view{"4X"});
    ASSERT_FALSE(unknown.has_value());
    EXPECT_FALSE(std::string_view{unknown.error().what()}.contains("instead of")) << unknown.error().what();
}

TEST(ByteAmountValidationTest, RejectDecimalRejectsDecimalUnits)
{
    for (const auto* amount : {"4kB", "4KB", "1MB", "1GB", "1.5GB", "1TB", "1PB", "1EB", "4kb"})
    {
        expectRejects(amount, ByteAmountValidation::DecimalUnits::REJECT_DECIMAL);
    }
    const auto rejected = ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(std::string_view{"4GB"});
    ASSERT_FALSE(rejected.has_value());
    EXPECT_TRUE(std::string_view{rejected.error().what()}.contains("GiB")) << rejected.error().what();
    /// Binary units and plain numbers stay accepted
    expectParses("4GiB", 4ULL << 30U);
    expectParses("4096", 4096);
    expectParses("4096B", 4096);
}

TEST(ByteAmountValidationTest, LiteralFactoryAcceptsIntegersAndStrings)
{
    EXPECT_EQ(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{int64_t{4096}}), 4096);
    EXPECT_EQ(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{std::string{"4KiB"}}), 4096);
    EXPECT_EQ(
        ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{std::string{"1.5GiB"}}),
        1'610'612'736);
    EXPECT_FALSE(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{int64_t{-1}}).has_value());
    EXPECT_FALSE(
        ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{std::string{"4Foo"}}).has_value());
    EXPECT_FALSE(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{1.5}).has_value());
    EXPECT_FALSE(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{true}).has_value());
    EXPECT_FALSE(ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(ConfigLiteral{}).has_value());
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<uint64_t> BUFFER_SIZE{
    Identifier::parse("buffer_size"),
    "Buffer size for the byte-amount test",
    [](const ConfigLiteral& literal) { return ByteAmountValidation{ByteAmountValidation::DecimalUnits::REJECT_DECIMAL}.parse(literal); },
    uint64_t{4096}};

/// NOLINTEND(bugprone-throwing-static-initialization)

uint64_t resolveBufferSize(const Schema<LiteralConfigValue, Ordered>& passed)
{
    auto [resolved, errors] = resolveConfigFullyQualified(passed, createConfigSchema(Identifier::parse("engine"), BUFFER_SIZE));
    EXPECT_TRUE(errors.empty()) << errors;
    return InstantiatedConfig{resolved}.get(BUFFER_SIZE);
}

TEST(ByteAmountValidationFieldTest, ResolvesHumanReadableAmountFromCommandLine)
{
    EXPECT_EQ(resolveBufferSize(parseCommandLineConfig({"--engine.buffer_size=8KiB"})), 8192);
    EXPECT_EQ(resolveBufferSize(parseCommandLineConfig({"--engine.buffer_size=1.5GiB"})), 1'610'612'736);
    EXPECT_EQ(resolveBufferSize(parseCommandLineConfig({"--engine.buffer_size=8192"})), 8192);
}

TEST(ByteAmountValidationFieldTest, ResolvesHumanReadableAmountFromYAML)
{
    EXPECT_EQ(resolveBufferSize(flattenYAMLConfig(YAML::Load("engine:\n  buffer_size: 2MiB\n"))), 2ULL << 20U);
    EXPECT_EQ(resolveBufferSize(flattenYAMLConfig(YAML::Load("engine:\n  buffer_size: 4096\n"))), 4096);
}

TEST(ByteAmountValidationFieldTest, RejectsInvalidAmount)
{
    auto [resolved, errors] = resolveConfigFullyQualified(
        parseCommandLineConfig({"--engine.buffer_size=4Foo"}), createConfigSchema(Identifier::parse("engine"), BUFFER_SIZE));
    EXPECT_EQ(errors.failedInstantiations.size(), 1);
}

}
}

/// NOLINTEND(readability-magic-numbers)
