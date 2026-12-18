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

#include <Configurations/Validation/ByteAmountValidation.hpp>

#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>
#include <variant>
#include <Configurations/ConfigLiteral.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
/// Intermediates use 128 bits so overflow checks reduce to comparisons (see the bounds in the comments below).
using UInt128 = unsigned __int128;

constexpr uint64_t DECIMAL_RADIX = 10;
constexpr uint64_t DECIMAL_BASE = 1000;
constexpr uint64_t BINARY_BASE = 1024;
/// The largest suffixes are E (1000^6) and Ei (1024^6 == 2^60).
constexpr uint64_t LARGEST_SUFFIX_EXPONENT = 6;
constexpr uint64_t LARGEST_MULTIPLIER_LOG2 = 60;
/// Bounding the fraction keeps `fraction * multiplier` within 128 bits (10^20 * 2^60 < 2^127).
constexpr size_t MAX_FRACTIONAL_DIGITS = 20;

constexpr uint64_t pow(const uint64_t base, const uint64_t exponent)
{
    uint64_t result = 1;
    for (uint64_t i = 0; i < exponent; ++i)
    {
        result *= base;
    }
    return result;
}

/// All multipliers fit into uint64_t, the largest being Ei = 2^60.
static_assert(pow(BINARY_BASE, LARGEST_SUFFIX_EXPONENT) == UInt128{1} << LARGEST_MULTIPLIER_LOG2);
static_assert(pow(DECIMAL_BASE, LARGEST_SUFFIX_EXPONENT) < UInt128{1} << LARGEST_MULTIPLIER_LOG2);

struct SuffixMultiplier
{
    std::string_view suffix;
    uint64_t multiplier;
    bool decimal;
};

/// Returns the multiplier for a lowercased unit prefix (the 'B' already stripped), or nullopt if unknown.
std::optional<SuffixMultiplier> multiplierForSuffix(const std::string_view suffix)
{
    static constexpr std::array<SuffixMultiplier, 13> SUFFIXES{
        {{.suffix = "", .multiplier = 1, .decimal = false},
         {.suffix = "k", .multiplier = pow(DECIMAL_BASE, 1), .decimal = true},
         {.suffix = "m", .multiplier = pow(DECIMAL_BASE, 2), .decimal = true},
         {.suffix = "g", .multiplier = pow(DECIMAL_BASE, 3), .decimal = true},
         {.suffix = "t", .multiplier = pow(DECIMAL_BASE, 4), .decimal = true},
         {.suffix = "p", .multiplier = pow(DECIMAL_BASE, 5), .decimal = true},
         {.suffix = "e", .multiplier = pow(DECIMAL_BASE, LARGEST_SUFFIX_EXPONENT), .decimal = true},
         {.suffix = "ki", .multiplier = pow(BINARY_BASE, 1), .decimal = false},
         {.suffix = "mi", .multiplier = pow(BINARY_BASE, 2), .decimal = false},
         {.suffix = "gi", .multiplier = pow(BINARY_BASE, 3), .decimal = false},
         {.suffix = "ti", .multiplier = pow(BINARY_BASE, 4), .decimal = false},
         {.suffix = "pi", .multiplier = pow(BINARY_BASE, 5), .decimal = false},
         {.suffix = "ei", .multiplier = pow(BINARY_BASE, LARGEST_SUFFIX_EXPONENT), .decimal = false}}};

    for (const auto& candidate : SUFFIXES)
    {
        if (candidate.suffix == suffix)
        {
            return candidate;
        }
    }
    return std::nullopt;
}

/// Strips the mandatory byte unit 'B' (in either case) and lowercases the prefix in front of it ("4KiB" -> "ki", "4kb" -> "k").
/// Returns nullopt if a unit lacks the 'B': "4Ki" and "4k" are rejected.
std::optional<std::string> normalizeSuffix(const std::string_view suffix)
{
    if (suffix.empty())
    {
        return std::string{};
    }
    if (suffix.back() != 'B' && suffix.back() != 'b')
    {
        return std::nullopt;
    }
    std::string normalized{suffix.substr(0, suffix.size() - 1)};
    for (auto& character : normalized)
    {
        character = static_cast<char>(std::tolower(static_cast<unsigned char>(character)));
    }
    return normalized;
}

std::string_view takeDigits(std::string_view& rest)
{
    size_t count = 0;
    while (count < rest.size() && (std::isdigit(static_cast<unsigned char>(rest[count])) != 0))
    {
        ++count;
    }
    const auto digits = rest.substr(0, count);
    rest.remove_prefix(count);
    return digits;
}

/// Parses the integer digits of a byte amount; fails if the value alone already exceeds uint64_t (the smallest multiplier is 1).
std::optional<UInt128> parseIntegerDigits(const std::string_view integerDigits)
{
    UInt128 integerPart = 0;
    for (const char digit : integerDigits)
    {
        integerPart = (integerPart * DECIMAL_RADIX) + static_cast<UInt128>(digit - '0');
        if (integerPart > UINT64_MAX)
        {
            return std::nullopt;
        }
    }
    return integerPart;
}

/// Scales the fractional digits by the multiplier; fails (with a reason) when the fraction does not resolve to whole bytes.
std::expected<UInt128, std::string_view> scaledFractionBytes(std::string_view fractionalDigits, const uint64_t multiplier)
{
    /// Trailing zeros do not change the value and would otherwise count against MAX_FRACTIONAL_DIGITS.
    while (!fractionalDigits.empty() && fractionalDigits.back() == '0')
    {
        fractionalDigits.remove_suffix(1);
    }
    if (fractionalDigits.empty())
    {
        return UInt128{0};
    }
    if (fractionalDigits.size() > MAX_FRACTIONAL_DIGITS)
    {
        return std::unexpected("too many fractional digits");
    }
    UInt128 fraction = 0;
    UInt128 fractionScale = 1;
    for (const char digit : fractionalDigits)
    {
        fraction = (fraction * DECIMAL_RADIX) + static_cast<UInt128>(digit - '0');
        fractionScale *= DECIMAL_RADIX;
    }
    /// fraction < 10^20 < 2^67 and multiplier <= 2^60, so the product stays within 128 bits.
    const UInt128 scaledFraction = fraction * static_cast<UInt128>(multiplier);
    if (scaledFraction % fractionScale != 0)
    {
        return std::unexpected("does not resolve to a whole number of bytes");
    }
    return scaledFraction / fractionScale;
}
}

std::expected<uint64_t, Exception> ByteAmountValidation::parse(const std::string_view amount) const
{
    const auto invalid = [&](const std::string_view reason)
    { return std::unexpected(InvalidConfigParameter("Invalid byte amount \"{}\": {}", amount, reason)); };

    if (amount.empty())
    {
        return invalid("empty value");
    }
    if (amount.front() == '-' || amount.front() == '+')
    {
        return invalid("signed values are not supported");
    }

    auto rest = amount;
    const auto integerDigits = takeDigits(rest);
    auto fractionalDigits = std::string_view{};
    if (!rest.empty() && rest.front() == '.')
    {
        rest.remove_prefix(1);
        fractionalDigits = takeDigits(rest);
        if (fractionalDigits.empty())
        {
            return invalid("expected digits after the decimal point");
        }
    }
    if (integerDigits.empty() && fractionalDigits.empty())
    {
        return invalid("expected a number before the unit suffix");
    }

    const auto prefix = normalizeSuffix(rest);
    if (!prefix.has_value())
    {
        /// Name the byte unit if the input is a known prefix without the B, e.g. "Gi" -> "GiB".
        /// A decimal prefix gets the binary unit if decimal units are rejected, e.g. "G" -> "GiB".
        const auto withByteUnit = normalizeSuffix(std::string{rest} + 'B');
        if (const auto unit = withByteUnit.and_then(multiplierForSuffix))
        {
            const auto suggestion = unit->decimal && decimalUnits == DecimalUnits::REJECT_DECIMAL
                ? fmt::format("{}iB", static_cast<char>(std::toupper(static_cast<unsigned char>(rest.front()))))
                : fmt::format("{}B", rest);
            return std::unexpected(InvalidConfigParameter(
                R"(Invalid byte amount "{}": byte units end in 'B', use "{}" instead of "{}")", amount, suggestion, rest));
        }
        return invalid("byte units end in 'B', e.g. 4KiB or 4B");
    }
    const auto unit = multiplierForSuffix(*prefix);
    if (!unit.has_value())
    {
        return invalid("unknown unit");
    }
    if (unit->decimal && decimalUnits == DecimalUnits::REJECT_DECIMAL)
    {
        return std::unexpected(InvalidConfigParameter(
            "Invalid byte amount \"{}\": decimal units (powers of 1000) are not accepted, use the binary unit {}iB (powers of 1024)",
            amount,
            static_cast<char>(std::toupper(static_cast<unsigned char>(prefix->front())))));
    }
    const uint64_t multiplier = unit->multiplier;

    const auto integerPart = parseIntegerDigits(integerDigits);
    if (!integerPart.has_value())
    {
        return invalid("value exceeds the maximum of 2^64 - 1 bytes");
    }
    const auto fractionBytes = scaledFractionBytes(fractionalDigits, multiplier);
    if (!fractionBytes.has_value())
    {
        return invalid(fractionBytes.error());
    }

    /// integerPart <= 2^64 - 1 and multiplier <= 2^60, so the sum stays well within 128 bits.
    const UInt128 result = (integerPart.value() * static_cast<UInt128>(multiplier)) + fractionBytes.value();
    if (result > UINT64_MAX)
    {
        return invalid("value exceeds the maximum of 2^64 - 1 bytes");
    }
    return static_cast<uint64_t>(result);
}

std::string formatByteAmount(const uint64_t bytes)
{
    static constexpr std::array<std::string_view, LARGEST_SUFFIX_EXPONENT> BINARY_SUFFIXES{"KiB", "MiB", "GiB", "TiB", "PiB", "EiB"};
    if (bytes == 0 || bytes % BINARY_BASE != 0)
    {
        return fmt::format("{}", bytes);
    }
    uint64_t value = bytes;
    size_t suffixIndex = 0;
    value /= BINARY_BASE;
    while (suffixIndex + 1 < BINARY_SUFFIXES.size() && value % BINARY_BASE == 0)
    {
        value /= BINARY_BASE;
        ++suffixIndex;
    }
    return fmt::format("{}{}", value, BINARY_SUFFIXES.at(suffixIndex));
}

std::expected<uint64_t, Exception> ByteAmountValidation::parse(const ConfigLiteral& literal) const
{
    if (const auto* integer = std::get_if<int64_t>(&literal))
    {
        if (*integer < 0)
        {
            return std::unexpected{InvalidConfigParameter("Invalid byte amount {}: must not be negative", *integer)};
        }
        return static_cast<uint64_t>(*integer);
    }
    if (const auto* string = std::get_if<std::string>(&literal))
    {
        return parse(std::string_view{*string});
    }
    return std::unexpected{InvalidConfigParameter(
        "Expected a byte amount, either a number of bytes or a number with a unit such as 4KiB or 1.5GiB, but got: {}", literal)};
}
}
