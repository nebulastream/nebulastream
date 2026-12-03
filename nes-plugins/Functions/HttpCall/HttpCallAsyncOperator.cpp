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

#include <HttpCallAsyncOperator.hpp>
#include <HttpCallDefaults.hpp>

#include <cerrno> /// NOLINT(misc-include-cleaner) EHOSTDOWN is provided by the platform errno declarations.
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <DataTypes/CheckedInteger.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/CheckedDeadline.hpp>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_state.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/ip/tcp.hpp> /// NOLINT(misc-include-cleaner) Public Asio TCP provider; cleaner misses its use through the alias.
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/beast/core/error.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/core/tcp_stream.hpp>
#include <boost/beast/http/error.hpp>
#include <boost/beast/http/field.hpp>
#include <boost/beast/http/message.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for request/response types.
#include <boost/beast/http/read.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for async_read.
#include <boost/beast/http/string_body.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for string_body.
#include <boost/beast/http/verb.hpp>
#include <boost/beast/http/write.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for async_write.
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; checker misattributes its error_code/category APIs.
#include <boost/url/parse.hpp>
#include <folly/ScopeGuard.h>
#include <ErrorHandling.hpp>
#include <HttpCallResolver.hpp>

namespace NES
{
namespace
{
namespace http = boost::beast::http;

bool isNonNullableVarsized(const DataType& type)
{
    return type.isType(DataType::Type::VARSIZED) && !type.nullable;
}

bool isNonNullableInteger(const DataType& type)
{
    return type.isInteger() && !type.nullable;
}

struct ReflectedHttpCallConfiguration
{
    AsyncInputAccessor bodyInput;
    AsyncInputAccessor urlInput;
    std::optional<AsyncInputAccessor> timeoutMillisInput;
    std::optional<AsyncInputAccessor> retriesInput;
};

struct HttpSlotState
{
    std::optional<boost::beast::tcp_stream> stream;
    boost::beast::flat_buffer buffer;
    std::string connectedTo;
};

class PreparedHttpCall final : public PreparedAsyncCall
{
public:
    PreparedHttpCall(
        std::shared_ptr<HttpSlotState> state,
        std::string body,
        std::string url,
        detail::ParsedHttpTarget parsedTarget,
        HttpTimeout timeout,
        HttpRetryCount retries)
        : PreparedAsyncCall(retries.get())
        , state(std::move(state))
        , body(std::move(body))
        , url(std::move(url))
        , parsedTarget(std::move(parsedTarget))
        , timeout(timeout)
    {
    }

    boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override
    {
        namespace asio = boost::asio;
        const auto deadline = timeout.deadlineFromNow();
        auto resetStreamOnFailure = folly::makeGuard([this] { state->stream.reset(); });
#ifdef __clang_analyzer__
        const asio::cancellation_state cancellation{};
#else
        const asio::cancellation_state cancellation = co_await asio::this_coro::cancellation_state;
#endif
        const auto checkDeadlineAndCancellation = [&] -> std::optional<AsyncError>
        {
            if (cancellation.cancelled() != asio::cancellation_type::none)
            {
                return AsyncError::cancelled();
            }
            if (std::chrono::steady_clock::now() >= deadline)
            {
                return detail::classifyHttpTransportError(asio::error::timed_out, url);
            }
            return std::nullopt;
        };
        if (const auto failure = checkDeadlineAndCancellation())
        {
            co_return std::unexpected(*failure);
        }
        if (!state->stream || state->connectedTo != parsedTarget.endpointKey)
        {
            auto endpoints = co_await detail::resolveHttpHost(parsedTarget.resolveHost, parsedTarget.port, deadline);
            if (!endpoints)
            {
                const auto dnsError = endpoints.error();
                if (dnsError == asio::error::timed_out || dnsError == asio::error::operation_aborted)
                {
                    co_return std::unexpected(detail::classifyHttpTransportError(dnsError, url));
                }
                const bool retryable = dnsError == asio::error::host_not_found_try_again || dnsError == asio::error::try_again;
                co_return std::unexpected(
                    AsyncError{.exception = IOError("HTTP_CALL DNS resolution failed: {}", dnsError.message()), .retryable = retryable});
            }
            if (const auto failure = checkDeadlineAndCancellation())
            {
                co_return std::unexpected(*failure);
            }
#ifdef __clang_analyzer__
            const asio::any_io_executor executor{};
#else
            const asio::any_io_executor executor = co_await asio::this_coro::executor;
#endif
            state->stream.emplace(executor);
            state->buffer.clear();
            state->stream->expires_at(deadline);
            boost::system::error_code error; /// NOLINT(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
            co_await state->stream->async_connect(*endpoints, asio::redirect_error(asio::use_awaitable, error));
            if (error)
            {
                co_return std::unexpected(detail::classifyHttpTransportError(error, url));
            }
            if (const auto failure = checkDeadlineAndCancellation())
            {
                co_return std::unexpected(*failure);
            }
            state->connectedTo = parsedTarget.endpointKey;
        }
        /// NOLINTBEGIN(misc-include-cleaner, readability-magic-numbers) request/string_body come from public Beast headers; 11 denotes HTTP/1.1.
        http::request<http::string_body> request{http::verb::post, parsedTarget.target, 11, body};
        /// NOLINTEND(misc-include-cleaner, readability-magic-numbers)
        request.set(http::field::host, parsedTarget.hostHeader);
        request.set(http::field::content_type, "text/plain");
        request.keep_alive(true);
        request.prepare_payload();
        state->stream->expires_at(deadline);
        boost::system::error_code error; /// NOLINT(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
        /// NOLINTBEGIN(misc-include-cleaner) async_write is declared by public boost/beast/http/write.hpp.
        co_await http::async_write(*state->stream, request, asio::redirect_error(asio::use_awaitable, error));
        /// NOLINTEND(misc-include-cleaner)
        if (error)
        {
            co_return std::unexpected(detail::classifyHttpTransportError(error, url));
        }
        if (const auto failure = checkDeadlineAndCancellation())
        {
            co_return std::unexpected(*failure);
        }
        /// NOLINTBEGIN(misc-include-cleaner) response is declared by public Beast message.hpp.
        http::response<http::string_body> response;
        /// NOLINTEND(misc-include-cleaner)
        state->stream->expires_at(deadline);
        /// NOLINTBEGIN(misc-include-cleaner) async_read is declared by public boost/beast/http/read.hpp.
        co_await http::async_read(*state->stream, state->buffer, response, asio::redirect_error(asio::use_awaitable, error));
        /// NOLINTEND(misc-include-cleaner)
        if (error)
        {
            co_return std::unexpected(detail::classifyHttpTransportError(error, url));
        }
        if (const auto failure = checkDeadlineAndCancellation())
        {
            co_return std::unexpected(*failure);
        }
        auto status = detail::checkHttpStatus(response.result_int(), url, response.body());
        if (!status)
        {
            co_return std::unexpected(status.error());
        }
        if (!response.keep_alive())
        {
            state->stream.reset();
        }
        resetStreamOnFailure.dismiss();
        co_return SharedRuntimeValues::make(std::move(response.body()));
    }

private:
    std::shared_ptr<HttpSlotState> state;
    std::string body, url;
    detail::ParsedHttpTarget parsedTarget;
    HttpTimeout timeout;
};
}

HttpTimeout HttpTimeout::defaultTimeout()
{
    return HttpTimeout{CheckedSteadyDuration::fromKnownSafeMillis(HTTP_CALL_DEFAULT_TIMEOUT_MILLIS)};
}

std::expected<HttpTimeout, Exception> HttpTimeout::parse(const RuntimeValueView value)
{
    PRECONDITION(isNonNullableInteger(value.getDataType()), "HTTP_CALL timeout must be a non-nullable integer");
    const auto millis = checkedUnsignedIntegerOption(value, "HTTP_CALL timeout");
    if (!millis)
    {
        return std::unexpected(millis.error());
    }
    if (*millis == 0)
    {
        return std::unexpected(ArithmeticalError("HTTP_CALL expects a positive timeout in milliseconds, got 0"));
    }
    const auto duration = CheckedSteadyDuration::create(*millis, "HTTP_CALL");
    if (!duration)
    {
        return std::unexpected(duration.error());
    }
    return HttpTimeout{*duration};
}

std::expected<HttpRetryCount, Exception> HttpRetryCount::parse(const RuntimeValueView value)
{
    PRECONDITION(isNonNullableInteger(value.getDataType()), "HTTP_CALL retries must be a non-nullable integer");
    const auto count = checkedUnsignedIntegerOption(value, "HTTP_CALL retries");
    if (!count)
    {
        return std::unexpected(count.error());
    }
    if (!std::in_range<size_t>(*count) || *count == std::numeric_limits<size_t>::max())
    {
        return std::unexpected(ArithmeticalError("HTTP_CALL expects a representable retry count, got {}", *count));
    }
    return HttpRetryCount{static_cast<size_t>(*count)};
}

HttpCallAsyncOperator::HttpCallAsyncOperator(
    AsyncInputAccessor body,
    AsyncInputAccessor url,
    std::optional<AsyncInputAccessor> timeoutMillis,
    std::optional<AsyncInputAccessor> retries)
    : bodyInput(std::move(body)), urlInput(std::move(url)), timeoutMillisInput(std::move(timeoutMillis)), retriesInput(std::move(retries))
{
    PRECONDITION(isNonNullableVarsized(bodyInput.getDataType()), "HTTP_CALL body must be non-nullable VARSIZED");
    PRECONDITION(isNonNullableVarsized(urlInput.getDataType()), "HTTP_CALL URL must be non-nullable VARSIZED");
    if (timeoutMillisInput)
    {
        PRECONDITION(isNonNullableInteger(timeoutMillisInput->getDataType()), "HTTP_CALL timeout must be a non-nullable integer");
    }
    if (retriesInput)
    {
        PRECONDITION(isNonNullableInteger(retriesInput->getDataType()), "HTTP_CALL retries must be a non-nullable integer");
    }
}

/// NOLINTBEGIN(readability-magic-numbers) HTTP status codes are protocol-defined values.
AsyncResult<void> detail::checkHttpStatus(unsigned status, std::string_view endpoint, std::string_view body)
{
    if (status >= 200 && status < 300)
    {
        return {};
    }
    const bool retryable = status == 408 || status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
    const auto error = IOError(
        "HTTP_CALL to {} got status {}: {}{}",
        endpoint,
        status,
        body,
        retryable ? ". Retrying this POST may duplicate server-side effects" : "");
    return std::unexpected(AsyncError{.exception = error, .retryable = retryable});
}

/// NOLINTEND(readability-magic-numbers)

/// NOLINTNEXTLINE(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
AsyncError detail::classifyHttpTransportError(const boost::system::error_code& error, std::string_view url)
{
    namespace asioError = boost::asio::error;
    if (error == asioError::operation_aborted)
    {
        return AsyncError::cancelled();
    }
    if (error == asioError::timed_out || error == boost::beast::error::timeout)
    {
        return {
            .exception
            = IOError("HTTP_CALL to {} timed out: {}. Retrying this POST may duplicate server-side effects", url, error.message()),
            .retryable = true};
    }
    /// NOLINTBEGIN(misc-include-cleaner) generic_category is declared by public boost/system/error_code.hpp.
    const bool retryable = error == asioError::connection_refused || error == asioError::connection_reset
        || error == asioError::connection_aborted || error == asioError::network_unreachable || error == asioError::network_down
        || error == asioError::host_unreachable
#ifdef EHOSTDOWN
        || error == boost::system::error_condition{EHOSTDOWN, boost::system::generic_category()}
#endif
        || error == asioError::try_again || error == asioError::eof || error == asioError::host_not_found_try_again
        || error == http::error::end_of_stream;
    /// NOLINTEND(misc-include-cleaner)
    const auto* const warning = retryable ? ". Retrying this POST may duplicate server-side effects" : "";
    return {
        .exception = IOError("HTTP_CALL to {} failed {}: {}{}", url, retryable ? "transiently" : "permanently", error.message(), warning),
        .retryable = retryable};
}

std::expected<detail::ParsedHttpTarget, Exception> detail::parseHttpTarget(std::string_view url)
{
    const auto parsed = boost::urls::parse_uri(url);
    if (!parsed || parsed->scheme() != "http" || parsed->encoded_host().empty())
    {
        return std::unexpected(FormattingError("HTTP_CALL needs an http:// url with a host, got {}", url));
    }
    std::string resolveHost;
    if (parsed->host_type() == boost::urls::host_type::ipv6)
    {
        std::string_view rawIpv6{parsed->encoded_host()};
        rawIpv6 = rawIpv6.substr(1, rawIpv6.size() - 2);
        const auto zonePos = rawIpv6.find("%25");
        resolveHost.assign(rawIpv6.substr(0, zonePos));
        if (zonePos != std::string_view::npos)
        {
            resolveHost.push_back('%');
            resolveHost.append(parsed->zone_id());
        }
    }
    else
    {
        resolveHost = parsed->host_address();
    }
    const std::string uriHost{parsed->encoded_host()};
    const auto explicitPort = parsed->port();
    std::string port = !explicitPort.empty() ? std::string{explicitPort} : "80";
    std::string hostHeader = (!explicitPort.empty() && explicitPort != "80") ? (uriHost + ":" + port) : uriHost;
    std::string endpointKey = uriHost + ":" + port;
    std::string target = parsed->encoded_target().empty() ? "/" : std::string{parsed->encoded_target()};
    return detail::ParsedHttpTarget{
        .resolveHost = std::move(resolveHost),
        .port = std::move(port),
        .hostHeader = std::move(hostHeader),
        .endpointKey = std::move(endpointKey),
        .target = std::move(target),
    };
}

std::expected<std::unique_ptr<PreparedAsyncCall>, Exception> /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
HttpCallAsyncOperator::prepare(AsyncExecutionContext& context, const AsyncInputValues& inputs) const
{
    const auto bodyValue = bodyInput(inputs);
    const auto urlValue = urlInput(inputs);
    std::string body{bodyValue.view().get<std::string_view>()};
    std::string url{urlValue.view().get<std::string_view>()};
    HttpTimeout timeout = HttpTimeout::defaultTimeout();
    if (timeoutMillisInput)
    {
        const auto timeoutValue = (*timeoutMillisInput)(inputs);
        auto parsedTimeout = HttpTimeout::parse(timeoutValue.view());
        if (!parsedTimeout)
        {
            return std::unexpected(parsedTimeout.error());
        }
        timeout = *parsedTimeout;
    }
    auto parsedTarget = detail::parseHttpTarget(url);
    if (!parsedTarget)
    {
        return std::unexpected(parsedTarget.error());
    }
    HttpRetryCount retries = HttpRetryCount::none();
    if (retriesInput)
    {
        const auto retriesValue = (*retriesInput)(inputs);
        auto parsedRetries = HttpRetryCount::parse(retriesValue.view());
        if (!parsedRetries)
        {
            return std::unexpected(parsedRetries.error());
        }
        retries = *parsedRetries;
    }
    auto state = context.getSharedSlotState<HttpSlotState>();
    return std::unique_ptr<PreparedAsyncCall>{
        std::make_unique<PreparedHttpCall>(std::move(state), std::move(body), std::move(url), std::move(*parsedTarget), timeout, retries)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::string_view HttpCallAsyncOperator::getType() const
{
    return "HttpCall";
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
Schema<UnqualifiedUnboundField, Ordered> HttpCallAsyncOperator::getWrittenFields() const
{
    return {{Identifier::parse("response"), DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE}}};
}

Reflected Reflector<HttpCallAsyncOperator>::operator()(const HttpCallAsyncOperator& op, const ReflectionContext& context) const
{
    return context.reflect(
        ReflectedHttpCallConfiguration{
            .bodyInput = op.bodyInput,
            .urlInput = op.urlInput,
            .timeoutMillisInput = op.timeoutMillisInput,
            .retriesInput = op.retriesInput});
}

HttpCallAsyncOperator Unreflector<HttpCallAsyncOperator>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    auto configuration = context.unreflect<ReflectedHttpCallConfiguration>(data);
    if (!isNonNullableVarsized(configuration.bodyInput.getDataType()) || !isNonNullableVarsized(configuration.urlInput.getDataType()))
    {
        throw CannotDeserialize("HTTP_CALL expects non-nullable VARSIZED body and URL inputs");
    }
    if (configuration.timeoutMillisInput && !isNonNullableInteger(configuration.timeoutMillisInput->getDataType()))
    {
        throw CannotDeserialize("HTTP_CALL timeout input must be a non-nullable integer");
    }
    if (configuration.retriesInput && !isNonNullableInteger(configuration.retriesInput->getDataType()))
    {
        throw CannotDeserialize("HTTP_CALL retries input must be a non-nullable integer");
    }
    return HttpCallAsyncOperator{
        std::move(configuration.bodyInput),
        std::move(configuration.urlInput),
        std::move(configuration.timeoutMillisInput),
        std::move(configuration.retriesInput)};
}
}
