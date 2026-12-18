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
/// NOLINTBEGIN(readability-magic-numbers) Numeric values are fixture data in these tests.
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <future>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/LogicalFunctionProvider.hpp>
#include <Functions/OperatorAsScalarLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncOperatorReflection.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/AsyncTestOperator.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio provider; cleaner misattributes co_spawn.
#include <boost/asio/error.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/address_v6.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/beast/core/error.hpp>
#include <boost/beast/core/flat_buffer.hpp>
#include <boost/beast/http/error.hpp>
#include <boost/beast/http/field.hpp>
#include <boost/beast/http/message.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for request type; cleaner misses this test's use.
#include <boost/beast/http/read.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for read; cleaner misses this test's use.
#include <boost/beast/http/status.hpp>
#include <boost/beast/http/string_body.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for string_body; cleaner misses this test's use.
#include <boost/beast/http/write.hpp> /// NOLINT(misc-include-cleaner) Public Beast provider for write; cleaner misses this test's use.
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; cleaner misattributes error_code.
#include <folly/ScopeGuard.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <HttpCallAsyncOperator.hpp>

namespace NES
{
namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const DataType text{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE};
const DataType integer{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};

/// NOLINTEND(bugprone-throwing-static-initialization)

LogicalFunction constant(DataType type, std::string value)
{
    return ConstantValueLogicalFunction{type, std::move(value)};
}

LogicalFunction httpCall(std::vector<LogicalFunction> args)
{
    return LogicalFunctionProvider::provide("HTTP_CALL", std::move(args));
}

AsyncOperator httpOperator(SharedRuntimeValues values)
{
    std::optional<AsyncInputAccessor> timeout;
    std::optional<AsyncInputAccessor> retries;
    if (values.size() > 2)
    {
        timeout.emplace(values[2].toOwned());
    }
    if (values.size() > 3)
    {
        retries.emplace(values[3].toOwned());
    }
    return HttpCallAsyncOperator{
        AsyncInputAccessor{values[0].toOwned()}, AsyncInputAccessor{values[1].toOwned()}, std::move(timeout), std::move(retries)};
}

std::expected<std::unique_ptr<PreparedAsyncCall>, Exception> prepareHttp(AsyncExecutionContext& context, SharedRuntimeValues values)
{
    return httpOperator(std::move(values)).prepare(context, AsyncInputValues{});
}

LogicalFunction inferEmpty(const LogicalFunction& function)
{
    return TypeInferenceContext{Schema<Field, Unordered>{}}.inferType(function);
}

boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> runAttempt(PreparedAsyncCall* const prepared)
{
#ifdef __clang_analyzer__
    static_cast<void>(prepared);
    co_return SharedRuntimeValues{};
#else
    co_await boost::asio::this_coro::throw_if_cancelled(false);
    co_return co_await prepared->executeAttempt();
#endif
}

boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> runAndCloseServer(
    boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> operation,
    boost::asio::ip::tcp::acceptor* const acceptor,
    std::optional<boost::asio::ip::tcp::socket>* const acceptedSocket)
{
    const auto closeServer = folly::makeGuard(
        [acceptor, acceptedSocket]
        {
            /// NOLINTNEXTLINE(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
            boost::system::error_code ignored;
            ignored = acceptor->close(ignored);
            if (*acceptedSocket)
            {
                ignored = (*acceptedSocket)->close(ignored);
            }
        });
#ifdef __clang_analyzer__
    static_cast<void>(operation);
    co_return SharedRuntimeValues{};
#else
    co_await boost::asio::this_coro::throw_if_cancelled(false);
    co_return co_await std::move(operation);
#endif
}
}

TEST(HttpCallFunctionTest, NativeConfigurationHasStableScalarOutput)
{
    const auto op = HttpCallAsyncOperator{
        AsyncInputAccessor{RuntimeValue{std::string{"body"}}}, AsyncInputAccessor{RuntimeValue{std::string{"http://localhost"}}}};
    EXPECT_EQ(op.getType(), "HttpCall");
    ASSERT_EQ(op.getWrittenFields().size(), 1);
    EXPECT_EQ(op.getWrittenFields().begin()->getDataType(), text);
    EXPECT_EQ(static_cast<const Identifier&>(op.getWrittenFields().begin()->getFullyQualifiedName()), Identifier::parse("response"));
}

TEST(HttpCallFunctionTest, LogicalInferenceAndChildRewritePreserveCallArguments)
{
    const auto call
        = httpCall({constant(text, "body"), constant(text, "http://localhost/echo"), constant(integer, "30000"), constant(integer, "2")});
    const auto inferred = inferEmpty(call);
    EXPECT_EQ(inferred.getDataType(), text);
    const auto originalArguments = call.getChildren();
    for (std::vector<LogicalFunction>::difference_type count = 2; count <= 4; ++count)
    {
        const auto scalar
            = inferEmpty(httpCall(std::vector<LogicalFunction>(originalArguments.begin(), originalArguments.begin() + count)));
        EXPECT_EQ(scalar.getDataType(), text);
        EXPECT_EQ(scalar.getAs<OperatorAsScalarLogicalFunction>()->getOutputName(), Identifier::parse("response"));
    }
    const auto configured = inferred.getAs<OperatorAsScalarLogicalFunction>();
    const auto& arguments = configured->getArguments();
    EXPECT_EQ(arguments.at(0).getDataType(), text);
    EXPECT_EQ(arguments.at(1).getDataType(), text);
    ASSERT_EQ(arguments.size(), 4U);
    EXPECT_EQ(inferred.getAs<OperatorAsScalarLogicalFunction>()->getOutputName(), Identifier::parse("response"));
    EXPECT_TRUE(
        std::ranges::equal(
            inferEmpty(inferred.withChildren(call.getChildren())).getChildren(), call.getChildren(), StructuralFunctionEqual{}));
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall({constant(text, "body"), constant(text, "http://localhost"), constant(integer, "0")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall({constant(text, "body"), constant(text, "not a URL")}))), ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall({constant(text, "body"), constant(text, "https://localhost")}))), ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall({constant(text, "body"), constant(text, "http:/no-host")}))), ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(DataType{DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE}, "256")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(integer, "30000"),
             constant(DataType{DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE}, "256")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE}, "body"), constant(text, "http://localhost")}))),
        ErrorCode::DifferentFieldTypeExpected);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"), constant(DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE}, "http://localhost")}))),
        ErrorCode::DifferentFieldTypeExpected);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(DataType{DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE}, "1000")}))),
        ErrorCode::DifferentFieldTypeExpected);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(integer, "30000"),
             constant(DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}, "-1")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}, "-1")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(
            inferEmpty(httpCall({constant(text, "body"), constant(text, "http://localhost"), constant(integer, "18446744073709551615")}))),
        ErrorCode::InvalidLiteral);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(integer, "30000"),
             constant(integer, "18446744073709551615")}))),
        ErrorCode::InvalidLiteral);
    EXPECT_THROW(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE}, "timeout")}))),
        Exception);
    const auto nullableRetry = ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE}, "2"};
    EXPECT_THROW(
        static_cast<void>(
            inferEmpty(httpCall({constant(text, "body"), constant(text, "http://localhost"), constant(integer, "30000"), nullableRetry}))),
        Exception);
    EXPECT_THROW(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(DataType{DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE}, "3.0")}))),
        Exception);
    EXPECT_THROW(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(integer, "30000"),
             constant(DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE}, "2")}))),
        Exception);
    EXPECT_THROW(
        static_cast<void>(inferEmpty(httpCall(
            {constant(text, "body"),
             constant(text, "http://localhost"),
             constant(integer, "30000"),
             constant(DataType{DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE}, "2.0")}))),
        Exception);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(LogicalFunctionProvider::provide("HTTP_CALL", {}))), ErrorCode::InvalidQuerySyntax);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(LogicalFunctionProvider::provide("HTTP_CALL", {constant(text, "body")}))),
        ErrorCode::InvalidQuerySyntax);
    auto tooMany
        = httpCall({constant(text, "body"), constant(text, "http://localhost"), constant(integer, "30000"), constant(integer, "0")})
              .getChildren();
    tooMany.push_back(constant(integer, "1"));
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(inferEmpty(LogicalFunctionProvider::provide("HTTP_CALL", tooMany))), ErrorCode::InvalidQuerySyntax);
}

TEST(HttpCallFunctionTest, RetryDefaultsAndExplicitCountsAreFixedAtPreparation)
{
    AsyncExecutionContext context;
    const auto defaults = prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"})).value();
    EXPECT_EQ(defaults->getMaxRetries(), size_t{0});
    const auto defaultsWithTimeout
        = prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{30000})).value();
    EXPECT_EQ(defaultsWithTimeout->getMaxRetries(), size_t{0});
    const auto explicitZero
        = prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{30000}, uint8_t{0}))
              .value();
    EXPECT_EQ(explicitZero->getMaxRetries(), size_t{0});
    const auto positive
        = prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{30000}, uint8_t{2}))
              .value();
    EXPECT_EQ(positive->getMaxRetries(), size_t{2});
    EXPECT_EQ(
        prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{30000}, int64_t{0}))
            .value()
            ->getMaxRetries(),
        size_t{0});
}

/// NOLINTBEGIN(misc-include-cleaner) Public provider attribution is verified; cleaner misses this callsite.
/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(HttpCallFunctionTest, FreshExecutionContextsPrepareIndependentConnectionState)
{
    boost::asio::io_context ioContext;
    boost::asio::ip::tcp::acceptor reserved{ioContext, {boost::asio::ip::tcp::v4(), 0}};
    const auto url = "http://127.0.0.1:" + std::to_string(reserved.local_endpoint().port());
    reserved.close();
    AsyncExecutionContext firstContext;
    AsyncExecutionContext secondContext;
    const auto first = prepareHttp(firstContext, SharedRuntimeValues::make(std::string{"one"}, url, uint64_t{1000}));
    const auto second = prepareHttp(secondContext, SharedRuntimeValues::make(std::string{"two"}, url, uint64_t{1000}));
    ASSERT_TRUE(first);
    ASSERT_TRUE(second);
    auto firstFuture = boost::asio::co_spawn(ioContext, runAttempt(first->get()), boost::asio::use_future);
    auto secondFuture = boost::asio::co_spawn(ioContext, runAttempt(second->get()), boost::asio::use_future);
    ioContext.run();
    const auto firstResult = firstFuture.get();
    const auto secondResult = secondFuture.get();
    ASSERT_FALSE(firstResult);
    ASSERT_FALSE(secondResult);
    EXPECT_TRUE(firstResult.error().retryable);
    EXPECT_TRUE(secondResult.error().retryable);
}

/// NOLINTEND(misc-include-cleaner)
/// NOLINTEND(misc-include-cleaner)

TEST(HttpCallFunctionTest, StatusAndTransportClassificationRetainRetryWhitelist)
{
    for (unsigned status = 100; status < 600; ++status)
    {
        const auto result = detail::checkHttpStatus(status, "http://test/endpoint", "response");
        const bool success = status >= 200 && status < 300;
        const bool retryable = status == 408 || status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
        EXPECT_EQ(result.has_value(), success) << status;
        if (!success)
        {
            EXPECT_EQ(result.error().retryable, retryable) << status;
        }
    }
    const std::string warningUrl{"http://test/endpoint"};
    const auto warning = detail::checkHttpStatus(503, warningUrl, "busy");
    ASSERT_FALSE(warning);
    const std::string message{warning.error().exception.what()};
    EXPECT_NE(message.find(warningUrl), std::string::npos);
    EXPECT_NE(message.find("503"), std::string::npos);
    EXPECT_NE(message.find("busy"), std::string::npos);
    EXPECT_NE(message.find("POST may duplicate server-side effects"), std::string::npos);

    namespace asioError = boost::asio::error;
    /// NOLINTNEXTLINE(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
    const std::vector<boost::system::error_code> transient{
        asioError::connection_refused,
        asioError::connection_reset,
        asioError::connection_aborted,
        asioError::timed_out,
        asioError::network_unreachable,
        asioError::network_down,
        asioError::host_unreachable,
        asioError::try_again,
        asioError::eof,
        asioError::host_not_found_try_again,
        boost::beast::error::timeout,
        boost::beast::http::error::end_of_stream};
    for (const auto& error : transient)
    {
        EXPECT_TRUE(detail::classifyHttpTransportError(error, "http://host").retryable);
    }
    const std::vector<boost::system::error_code> permanent{
        asioError::host_not_found,
        asioError::no_recovery,
        asioError::invalid_argument,
        asioError::access_denied,
        boost::beast::http::error::bad_status,
        boost::beast::http::error::bad_content_length,
        boost::beast::http::error::partial_message,
        boost::beast::http::error::body_limit};
    for (const auto& error : permanent)
    {
        EXPECT_FALSE(detail::classifyHttpTransportError(error, "http://host").retryable);
    }
    const auto cancelled = detail::classifyHttpTransportError(asioError::operation_aborted, "http://host");
    EXPECT_FALSE(cancelled.retryable);
    EXPECT_NE(std::string{cancelled.exception.what()}.find("Async operation cancelled"), std::string::npos);
}

TEST(HttpCallFunctionTest, LogicalCallReflectionRetainsOptionsAndReplacementArguments)
{
    const auto call
        = httpCall({constant(text, "body"), constant(text, "http://localhost/one"), constant(integer, "30000"), constant(integer, "2")});
    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto reflected = ReflectionContext{writerState}.reflect(call);
    const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto restored = reader.unreflect<LogicalFunction>(reflected);
    EXPECT_EQ(restored.getType(), call.getType());
    EXPECT_TRUE(std::ranges::equal(restored.getChildren(), call.getChildren(), StructuralFunctionEqual{}));
    EXPECT_EQ(restored.getDataType(), call.getDataType());
    EXPECT_NE(
        call.explain(ExplainVerbosity::Short),
        httpCall({constant(text, "body"), constant(text, "http://localhost/other"), constant(integer, "30000"), constant(integer, "2")})
            .explain(ExplainVerbosity::Short));
    const auto operatorCopy = AsyncOperator{
        httpOperator(SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{30000}, uint64_t{2}))};
    const auto reflectedOperator = ReflectionContext{}.reflect(operatorCopy);
    const auto restoredOperator = ReflectionContext{}.unreflect<AsyncOperator>(reflectedOperator);
    EXPECT_EQ(restoredOperator.getType(), operatorCopy.getType());
    EXPECT_EQ(restoredOperator.getWrittenFields(), operatorCopy.getWrittenFields());
    AsyncExecutionContext context;
    EXPECT_EQ(restoredOperator.prepare(context, AsyncInputValues{}).value()->getMaxRetries(), size_t{2});
    auto changed = call.getChildren();
    changed[3] = constant(integer, "3");
    EXPECT_EQ(call.withChildren(changed).getChildren(), changed);
}

TEST(HttpCallFunctionTest, PreparedInvocationOwnsInputsAcrossRepeatedAttempts)
{
    boost::asio::io_context ioContext;
    boost::asio::ip::tcp::acceptor reserved{ioContext, {boost::asio::ip::tcp::v4(), 0}};
    const auto url = "http://127.0.0.1:" + std::to_string(reserved.local_endpoint().port());
    reserved.close();
    AsyncExecutionContext context;
    auto values = SharedRuntimeValues::make(std::string{"original"}, url, uint64_t{1000}, uint8_t{2});
    const auto prepared = prepareHttp(context, values).value();
    values = SharedRuntimeValues::make(std::string{"changed"}, std::string{"not a URL"}, int64_t{-1}, int64_t{-1});
    EXPECT_EQ(prepared->getMaxRetries(), size_t{2});
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        auto future = boost::asio::co_spawn(ioContext, runAttempt(prepared.get()), boost::asio::use_future);
        ioContext.run();
        const auto result = future.get();
        ASSERT_FALSE(result);
        EXPECT_TRUE(result.error().retryable);
        ioContext.restart();
    }
}

TEST(HttpCallFunctionTest, DynamicBadOptionsFailSynchronouslyDuringPreparation)
{
    AsyncExecutionContext context;
    EXPECT_EQ(
        prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"not a URL"})).error().code(),
        ErrorCode::FormattingError);
    EXPECT_EQ(
        prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{0})).error().code(),
        ErrorCode::ArithmeticalError);
    EXPECT_EQ(
        prepareHttp(
            context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, std::numeric_limits<uint64_t>::max()))
            .error()
            .code(),
        ErrorCode::ArithmeticalError);
    EXPECT_EQ(
        prepareHttp(
            context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, std::numeric_limits<int64_t>::max()))
            .error()
            .code(),
        ErrorCode::ArithmeticalError);
    EXPECT_EQ(
        prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, std::string{"http://localhost"}, uint64_t{100}, int64_t{-1}))
            .error()
            .code(),
        ErrorCode::ArithmeticalError);
    EXPECT_EQ(
        prepareHttp(
            context,
            SharedRuntimeValues::make(
                std::string{"body"}, std::string{"http://localhost"}, uint64_t{100}, std::numeric_limits<uint64_t>::max()))
            .error()
            .code(),
        ErrorCode::ArithmeticalError);

    struct RawHttpWire
    {
        AsyncInputAccessor bodyInput;
        AsyncInputAccessor urlInput;
        std::optional<AsyncInputAccessor> timeoutMillisInput;
        std::optional<AsyncInputAccessor> retriesInput;
    };

    const auto malformedTimeoutWire = ReflectionContext{}.reflect(
        RawHttpWire{
            .bodyInput = AsyncInputAccessor{RuntimeValue{std::string{"body"}}},
            .urlInput = AsyncInputAccessor{RuntimeValue{std::string{"http://localhost"}}},
            .timeoutMillisInput = AsyncInputAccessor{RuntimeValue{std::string{"not a timeout"}}},
            .retriesInput = std::nullopt});
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(ReflectionContext{}.unreflect<HttpCallAsyncOperator>(malformedTimeoutWire)), ErrorCode::CannotDeserialize);
}

/// NOLINTBEGIN(misc-include-cleaner) Public provider attribution is verified; cleaner misses this callsite.
/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(HttpCallFunctionTest, DirectPreparedAttemptReportsCancellationAsAnAsyncError)
{
    namespace asio = boost::asio;
    namespace http = boost::beast::http;
    asio::io_context ioContext;
    asio::ip::tcp::acceptor acceptor{ioContext, {asio::ip::tcp::v4(), 0}};
    const auto url = "http://127.0.0.1:" + std::to_string(acceptor.local_endpoint().port());
    std::optional<asio::ip::tcp::socket> acceptedSocket;
    boost::beast::flat_buffer serverBuffer;
    http::request<http::string_body> serverRequest;
    asio::cancellation_signal cancellation;

    acceptor.async_accept(
        [&](const boost::system::error_code acceptError, asio::ip::tcp::socket socket)
        {
            if (acceptError)
            {
                return;
            }
            acceptedSocket.emplace(std::move(socket));
            http::async_read(
                *acceptedSocket,
                serverBuffer,
                serverRequest,
                [&](const boost::system::error_code readError, const std::size_t)
                {
                    if (!readError)
                    {
                        asio::post(ioContext, [&] { cancellation.emit(asio::cancellation_type::terminal); });
                    }
                });
        });

    AsyncExecutionContext context;
    auto prepared = prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, url, uint64_t{30000})).value();
    auto future = asio::co_spawn(
        ioContext,
        runAndCloseServer(runAttempt(prepared.get()), &acceptor, &acceptedSocket),
        asio::bind_cancellation_slot(cancellation.slot(), asio::use_future));
    ioContext.run();
    const auto result = future.get();
    ASSERT_FALSE(result);
    EXPECT_FALSE(result.error().retryable);
    EXPECT_NE(std::string{result.error().exception.what()}.find("Async operation cancelled"), std::string::npos);
}

/// NOLINTEND(misc-include-cleaner)
/// NOLINTEND(misc-include-cleaner)

TEST(HttpCallFunctionTest, PreparedInvocationRetainsSlotStateAfterContextDestruction)
{
    namespace asio = boost::asio;
    asio::io_context ioContext;
    asio::ip::tcp::acceptor reserved{ioContext, {asio::ip::tcp::v4(), 0}};
    const auto url = "http://127.0.0.1:" + std::to_string(reserved.local_endpoint().port());
    reserved.close();
    auto prepared = [&]
    {
        AsyncExecutionContext context;
        return prepareHttp(context, SharedRuntimeValues::make(std::string{"body"}, url, uint64_t{1000})).value();
    }();

    auto future = asio::co_spawn(ioContext, runAttempt(prepared.get()), asio::use_future);
    ioContext.run();
    const auto result = future.get();
    ASSERT_FALSE(result);
    EXPECT_TRUE(result.error().retryable);
}

TEST(HttpCallFunctionTest, ParseHttpTargetHandlesIpv6AndRfc9110HostHeader)
{
    const auto omittedPort = detail::parseHttpTarget("http://example.com/path?x=1").value();
    EXPECT_EQ(omittedPort.resolveHost, "example.com");
    EXPECT_EQ(omittedPort.port, "80");
    EXPECT_EQ(omittedPort.hostHeader, "example.com");
    EXPECT_EQ(omittedPort.endpointKey, "example.com:80");
    EXPECT_EQ(omittedPort.target, "/path?x=1");

    const auto explicitDefaultPort = detail::parseHttpTarget("http://example.com:80/path").value();
    EXPECT_EQ(explicitDefaultPort.resolveHost, "example.com");
    EXPECT_EQ(explicitDefaultPort.port, "80");
    EXPECT_EQ(explicitDefaultPort.hostHeader, "example.com");
    EXPECT_EQ(explicitDefaultPort.endpointKey, "example.com:80");

    const auto emptyPort = detail::parseHttpTarget("http://example.com:/path").value();
    EXPECT_EQ(emptyPort.resolveHost, "example.com");
    EXPECT_EQ(emptyPort.port, "80");
    EXPECT_EQ(emptyPort.hostHeader, "example.com");
    EXPECT_EQ(emptyPort.endpointKey, "example.com:80");

    const auto customPort = detail::parseHttpTarget("http://example.com:8080/path").value();
    EXPECT_EQ(customPort.resolveHost, "example.com");
    EXPECT_EQ(customPort.port, "8080");
    EXPECT_EQ(customPort.hostHeader, "example.com:8080");
    EXPECT_EQ(customPort.endpointKey, "example.com:8080");

    const auto ipv6DefaultPort = detail::parseHttpTarget("http://[::1]/").value();
    EXPECT_EQ(ipv6DefaultPort.resolveHost, "::1");
    EXPECT_EQ(ipv6DefaultPort.port, "80");
    EXPECT_EQ(ipv6DefaultPort.hostHeader, "[::1]");
    EXPECT_EQ(ipv6DefaultPort.endpointKey, "[::1]:80");

    const auto ipv6Explicit80 = detail::parseHttpTarget("http://[::1]:80/").value();
    EXPECT_EQ(ipv6Explicit80.resolveHost, "::1");
    EXPECT_EQ(ipv6Explicit80.port, "80");
    EXPECT_EQ(ipv6Explicit80.hostHeader, "[::1]");
    EXPECT_EQ(ipv6Explicit80.endpointKey, "[::1]:80");

    const auto ipv6CustomPort = detail::parseHttpTarget("http://[::1]:8080/echo").value();
    EXPECT_EQ(ipv6CustomPort.resolveHost, "::1");
    EXPECT_EQ(ipv6CustomPort.port, "8080");
    EXPECT_EQ(ipv6CustomPort.hostHeader, "[::1]:8080");
    EXPECT_EQ(ipv6CustomPort.endpointKey, "[::1]:8080");
    EXPECT_EQ(ipv6CustomPort.target, "/echo");

    const auto ipv6ZoneId = detail::parseHttpTarget("http://[fe80::1%25lo0]:8080/echo").value();
    EXPECT_EQ(ipv6ZoneId.resolveHost, "fe80::1%lo0");
    EXPECT_EQ(ipv6ZoneId.port, "8080");
    EXPECT_EQ(ipv6ZoneId.hostHeader, "[fe80::1%25lo0]:8080");
    EXPECT_EQ(ipv6ZoneId.endpointKey, "[fe80::1%25lo0]:8080");
}

/// NOLINTBEGIN(misc-include-cleaner) Public provider attribution is verified; cleaner misses this callsite.
TEST(HttpCallFunctionTest, Ipv6LoopbackExchangeResolvesUnbracketedHostAndSendsBracketedHostHeader)
{
    namespace asio = boost::asio;
    namespace http = boost::beast::http;

    asio::io_context ioContext;
    asio::ip::tcp::acceptor acceptor{ioContext};
    boost::system::error_code setupError;
    if (acceptor.open(asio::ip::tcp::v6(), setupError))
    {
        GTEST_SKIP() << "IPv6 sockets unavailable: " << setupError.message();
    }
    if (acceptor.bind({asio::ip::make_address_v6("::1"), 0}, setupError))
    {
        GTEST_SKIP() << "IPv6 loopback unavailable: " << setupError.message();
    }
    ASSERT_FALSE(acceptor.listen(asio::socket_base::max_listen_connections, setupError)) << setupError.message();

    const auto port = acceptor.local_endpoint().port();
    const auto url = "http://[::1]:" + std::to_string(port) + "/echo";
    std::string receivedHostHeader;
    std::optional<asio::ip::tcp::socket> acceptedSocket;
    boost::beast::flat_buffer serverBuffer;
    http::request<http::string_body> serverRequest;
    http::response<http::string_body> serverResponse;

    acceptor.async_accept(
        [&](const boost::system::error_code acceptError, asio::ip::tcp::socket socket)
        {
            if (acceptError)
            {
                return;
            }
            acceptedSocket.emplace(std::move(socket));
            http::async_read(
                *acceptedSocket,
                serverBuffer,
                serverRequest,
                [&](const boost::system::error_code readError, const std::size_t)
                {
                    if (readError)
                    {
                        return;
                    }
                    if (const auto host = serverRequest.find(http::field::host); host != serverRequest.end())
                    {
                        receivedHostHeader = std::string{host->value()};
                    }
                    serverResponse = http::response<http::string_body>{http::status::ok, serverRequest.version()};
                    serverResponse.keep_alive(false);
                    serverResponse.body() = "ipv6-ok:" + serverRequest.body();
                    serverResponse.prepare_payload();
                    http::async_write(*acceptedSocket, serverResponse, [](const boost::system::error_code, const std::size_t) { });
                });
        });

    auto future = asio::co_spawn(
        ioContext,
        runAndCloseServer(
            invokeOnce(httpOperator(SharedRuntimeValues::make(std::string{"payload"}, url, uint64_t{5000})), AsyncInputValues{}),
            &acceptor,
            &acceptedSocket),
        asio::use_future);
    ioContext.run();

    const auto result = future.get();
    ASSERT_TRUE(result) << result.error().exception.what();
    ASSERT_EQ(result->size(), 1U);
    EXPECT_EQ((*result)[0].get<std::string_view>(), "ipv6-ok:payload");
    EXPECT_EQ(receivedHostHeader, "[::1]:" + std::to_string(port));
}

/// NOLINTEND(misc-include-cleaner)
}

/// NOLINTEND(readability-magic-numbers)
