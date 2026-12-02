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

#include <compare>
#include <cstddef>
#include <optional>
#include <ErrorHandling.hpp>

namespace NES
{

/// Encodes the guarantee that a size or count is strictly positive (>= 1).
class NonZeroSize
{
public:
    constexpr explicit NonZeroSize(const size_t value) : value(value) { PRECONDITION(value > 0, "NonZeroSize must be positive"); }

    [[nodiscard]] static constexpr std::optional<NonZeroSize> tryCreate(const size_t value) noexcept
    {
        if (value == 0)
        {
            return std::nullopt;
        }
        return NonZeroSize{value};
    }

    [[nodiscard]] constexpr size_t get() const noexcept { return value; }

    friend constexpr std::strong_ordering operator<=>(const NonZeroSize&, const NonZeroSize&) = default;

private:
    size_t value;
};

}
