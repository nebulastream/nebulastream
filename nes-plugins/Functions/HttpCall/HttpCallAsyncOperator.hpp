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
#include <cstddef>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Schema/Schema.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Util/CheckedDeadline.hpp>
#include <boost/system/error_code.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
/// Positive timeout validated against the steady-clock horizon so per-attempt deadlines never overflow.
class HttpTimeout
{
public:
    [[nodiscard]] static HttpTimeout defaultTimeout();
    [[nodiscard]] static std::expected<HttpTimeout, Exception> parse(RuntimeValueView value);

    [[nodiscard]] std::chrono::steady_clock::time_point deadlineFromNow() const noexcept { return duration.deadlineFromNow(); }

private:
    explicit constexpr HttpTimeout(CheckedSteadyDuration duration) noexcept : duration(duration) { }

    CheckedSteadyDuration duration;
};

/// Non-negative retry count strictly below size_t::max() so `1 + retries` total attempts cannot overflow.
class HttpRetryCount
{
public:
    [[nodiscard]] static constexpr HttpRetryCount none() noexcept { return HttpRetryCount{0}; }

    [[nodiscard]] static std::expected<HttpRetryCount, Exception> parse(RuntimeValueView value);

    [[nodiscard]] constexpr size_t get() const noexcept { return retries; }

private:
    explicit constexpr HttpRetryCount(size_t retries) noexcept : retries(retries) { }

    size_t retries;
};

namespace detail
{
struct ParsedHttpTarget
{
    std::string resolveHost;
    std::string port;
    std::string hostHeader;
    std::string endpointKey;
    std::string target;
};

std::expected<ParsedHttpTarget, Exception> parseHttpTarget(std::string_view url);
AsyncResult<void> checkHttpStatus(unsigned status, std::string_view endpoint, std::string_view body);
AsyncError classifyHttpTransportError(const boost::system::error_code& error, std::string_view url);
}

struct HttpCallAsyncOperator
{
    HttpCallAsyncOperator(
        AsyncInputAccessor body,
        AsyncInputAccessor url,
        std::optional<AsyncInputAccessor> timeoutMillis = std::nullopt,
        std::optional<AsyncInputAccessor> retries = std::nullopt);
    [[nodiscard]] std::string_view getType() const;
    [[nodiscard]] Schema<UnqualifiedUnboundField, Ordered> getWrittenFields() const;
    [[nodiscard]] std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
    prepare(AsyncExecutionContext& context, const AsyncInputValues& inputs) const;

private:
    friend struct Reflector<HttpCallAsyncOperator>;
    friend struct Unreflector<HttpCallAsyncOperator>;
    AsyncInputAccessor bodyInput;
    AsyncInputAccessor urlInput;
    std::optional<AsyncInputAccessor> timeoutMillisInput;
    std::optional<AsyncInputAccessor> retriesInput;
};

template <>
struct Reflector<HttpCallAsyncOperator>
{
    Reflected operator()(const HttpCallAsyncOperator&, const ReflectionContext&) const;
};

template <>
struct Unreflector<HttpCallAsyncOperator>
{
    HttpCallAsyncOperator operator()(const Reflected&, const ReflectionContext&) const;
};

static_assert(AsyncOperatorConcept<HttpCallAsyncOperator>);
}
