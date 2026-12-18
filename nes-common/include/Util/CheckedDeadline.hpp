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

#include <chrono>
#include <cstdint>
#include <expected>
#include <string_view>
#include <utility>
#include <ErrorHandling.hpp>

namespace NES
{

/// Validate before narrowing milliseconds, converting to clock ticks, or adding to the current time.
/// Zero is allowed; functions whose options must be positive should reject it themselves.
[[nodiscard]] inline std::expected<std::chrono::steady_clock::time_point, Exception>
checkedSteadyDeadline(const uint64_t millis, const std::string_view operation, const std::chrono::steady_clock::time_point now)
{
    using Clock = std::chrono::steady_clock;
    using Milliseconds = std::chrono::milliseconds;
    auto available = Clock::duration::max();
    if (now.time_since_epoch() > Clock::duration::zero())
    {
        available -= now.time_since_epoch();
    }
    const auto maxMillis = std::chrono::duration_cast<Milliseconds>(available).count();
    if (!std::in_range<Milliseconds::rep>(millis) || std::cmp_greater(millis, maxMillis))
    {
        return std::unexpected(ArithmeticalError("{} duration {} ms exceeds the representable steady-clock deadline", operation, millis));
    }
    return now + std::chrono::duration_cast<Clock::duration>(Milliseconds{static_cast<Milliseconds::rep>(millis)});
}

[[nodiscard]] inline std::expected<std::chrono::steady_clock::time_point, Exception>
checkedSteadyDeadline(const uint64_t millis, const std::string_view operation)
{
    return checkedSteadyDeadline(millis, operation, std::chrono::steady_clock::now());
}

/// Non-negative duration validated once against the steady-clock horizon so subsequent deadline computations cannot overflow.
class CheckedSteadyDuration
{
public:
    using Clock = std::chrono::steady_clock;

    [[nodiscard]] static std::expected<CheckedSteadyDuration, Exception>
    create(const uint64_t millis, const std::string_view operation, const Clock::time_point now)
    {
        if (const auto deadline = checkedSteadyDeadline(millis, operation, now); !deadline)
        {
            return std::unexpected(deadline.error());
        }
        return CheckedSteadyDuration{millis};
    }

    [[nodiscard]] static std::expected<CheckedSteadyDuration, Exception> create(const uint64_t millis, const std::string_view operation)
    {
        return create(millis, operation, Clock::now());
    }

    [[nodiscard]] static constexpr CheckedSteadyDuration fromKnownSafeMillis(const uint64_t millis)
    {
        using Milliseconds = std::chrono::milliseconds;
        constexpr auto maxMillis = std::chrono::duration_cast<Milliseconds>(Clock::duration::max()).count();
        PRECONDITION(
            std::in_range<Milliseconds::rep>(millis) && std::cmp_less_equal(millis, maxMillis),
            "Known steady duration {} ms exceeds steady-clock range",
            millis);
        return CheckedSteadyDuration{millis};
    }

    [[nodiscard]] constexpr uint64_t countMillis() const noexcept { return millis; }

    [[nodiscard]] constexpr Clock::time_point deadlineFrom(const Clock::time_point now) const noexcept
    {
        const auto ticks
            = std::chrono::duration_cast<Clock::duration>(std::chrono::milliseconds{static_cast<std::chrono::milliseconds::rep>(millis)});
        if (now.time_since_epoch() > Clock::duration::zero() && ticks > Clock::duration::max() - now.time_since_epoch())
        {
            return Clock::time_point::max();
        }
        return now + ticks;
    }

    [[nodiscard]] Clock::time_point deadlineFromNow() const noexcept { return deadlineFrom(Clock::now()); }

    friend constexpr bool operator==(const CheckedSteadyDuration&, const CheckedSteadyDuration&) = default;

private:
    constexpr explicit CheckedSteadyDuration(const uint64_t millis) noexcept : millis(millis) { }

    uint64_t millis;
};

}
