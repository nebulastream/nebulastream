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

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <Configurations/ConfigLiteral.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// @brief Parses byte amounts of config fields: a plain number of bytes ("4096") or a number with a unit ("4KiB", "1.5GiB").
/// - a unit is a prefix followed by the mandatory byte unit B: "4KiB", "4B"; "4Ki" is rejected
/// - binary prefixes Ki, Mi, Gi, Ti, Pi, Ei scale by powers of 1024
/// - decimal prefixes k, M, G, T, P, E scale by powers of 1000, but only with ACCEPT_DECIMAL
/// - matching is case-insensitive: "4KiB" == "4kib" == "4KIB"
/// - fractional values must scale to a whole number of bytes: "1.5GiB" == 1610612736, "1.5" is rejected
/// Rejects signed values, non-integral results, results exceeding UINT64_MAX, empty input, bare, unknown or B-less units,
/// and more than 20 significant fractional digits.
class ByteAmountValidation final
{
public:
    /// Prefer REJECT_DECIMAL: many people read "GB" as 1024^3 bytes, so "4GB" would silently be 4 * 1000^3 bytes.
    /// Use ACCEPT_DECIMAL only for options where a power of 1000 is the natural unit.
    enum class DecimalUnits : uint8_t
    {
        REJECT_DECIMAL,
        ACCEPT_DECIMAL
    };

private:
    DecimalUnits decimalUnits;

public:
    explicit ByteAmountValidation(DecimalUnits decimalUnits) : decimalUnits(decimalUnits) { }

    [[nodiscard]] std::expected<uint64_t, Exception> parse(std::string_view amount) const;

    /// Config field factory: accepts a non-negative integer literal (a plain number of bytes) or a string literal for parse.
    [[nodiscard]] std::expected<uint64_t, Exception> parse(const ConfigLiteral& literal) const;
};

/// Renders a byte count with the largest binary unit that represents it exactly ("4KiB", "256MiB"),
/// or as a plain number if it is not a multiple of 1024. ByteAmountValidation{REJECT_DECIMAL}.parse(formatByteAmount(x)) == x.
std::string formatByteAmount(uint64_t bytes);

}
