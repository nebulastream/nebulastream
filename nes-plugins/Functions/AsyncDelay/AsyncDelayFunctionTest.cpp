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
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <future>
#include <initializer_list>
#include <limits>
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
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
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio provider; cleaner misattributes calls.
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_future.hpp>
#include <gtest/gtest.h>
#include <AsyncDelayAsyncOperator.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const DataType integer{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};

AsyncOperator delayOperator(RuntimeValue value, RuntimeValue millis)
{
    return AsyncDelayAsyncOperator{AsyncInputAccessor{std::move(value)}, AsyncInputAccessor{std::move(millis)}};
}

std::expected<std::unique_ptr<PreparedAsyncCall>, Exception> prepareDelay(AsyncExecutionContext& context, SharedRuntimeValues values)
{
    return delayOperator(values[0].toOwned(), values[1].toOwned()).prepare(context, AsyncInputValues{});
}

LogicalFunction delayCall(std::vector<LogicalFunction> args)
{
    return LogicalFunctionProvider::provide("ASYNC_DELAY", std::move(args));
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
}

TEST(AsyncDelayFunctionTest, NativeConfigurationSignatureAndInitialValueType)
{
    const auto op = delayOperator(RuntimeValue{int64_t{1}}, RuntimeValue{uint64_t{0}});
    EXPECT_EQ(op.getType(), "AsyncDelay");
    const auto output = op.getWrittenFields();
    ASSERT_EQ(output.size(), 1);
    EXPECT_EQ(output.begin()->getDataType(), integer);
    EXPECT_EQ(static_cast<const Identifier&>(output.begin()->getFullyQualifiedName()), Identifier::parse("value"));
    EXPECT_EQ(
        delayOperator(RuntimeValue{std::string{"value"}}, RuntimeValue{uint64_t{0}}).getWrittenFields().begin()->getDataType().type,
        DataType::Type::VARSIZED);
    const auto scalar = LogicalFunctionProvider::provide(
        "ASYNC_DELAY", {ConstantValueLogicalFunction{integer, "1"}, ConstantValueLogicalFunction{integer, "0"}});
    EXPECT_EQ(scalar.getAs<OperatorAsScalarLogicalFunction>()->getOutputName(), Identifier::parse("value"));
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(LogicalFunctionProvider::provide("ASYNC_DELAY", {ConstantValueLogicalFunction{integer, "1"}})
                              .withInferredDataType(Schema<Field, Unordered>{})),
        ErrorCode::InvalidQuerySyntax);
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(LogicalFunctionProvider::provide(
                              "ASYNC_DELAY",
                              {ConstantValueLogicalFunction{integer, "1"},
                               ConstantValueLogicalFunction{integer, "0"},
                               ConstantValueLogicalFunction{integer, "1"}})
                              .withInferredDataType(Schema<Field, Unordered>{})),
        ErrorCode::InvalidQuerySyntax);
}

TEST(AsyncDelayFunctionTest, LogicalInferenceAndRewriteKeepArgumentsOutsideConfiguration)
{
    const auto one = ConstantValueLogicalFunction{integer, "1"};
    const auto zero = ConstantValueLogicalFunction{integer, "0"};
    const auto call = delayCall({one, zero}).withInferredDataType(Schema<Field, Unordered>{});
    EXPECT_EQ(call.getDataType(), integer);
    EXPECT_EQ(call.getAs<OperatorAsScalarLogicalFunction>()->getArguments().size(), 2);
    const auto nullable = DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
    const auto widened
        = call.withChildren({ConstantValueLogicalFunction{nullable, "2"}, zero}).withInferredDataType(Schema<Field, Unordered>{});
    EXPECT_EQ(widened.getDataType(), nullable);
    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto reflected = ReflectionContext{writerState}.reflect(call);
    const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto restored = reader.unreflect<LogicalFunction>(reflected);
    EXPECT_TRUE(std::ranges::equal(restored.getChildren(), call.getChildren(), StructuralFunctionEqual{}));
    ASSERT_EQ(restored.getAs<OperatorAsScalarLogicalFunction>()->getArguments().size(), 2U);
}

TEST(AsyncDelayFunctionTest, ZeroDelayReturnsOnlyTypedValueAndPreparedCallCanBeReused)
{
    boost::asio::io_context ioContext;
    const DataType nullable{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
    const AsyncOperator nullableOp = delayOperator(RuntimeValue::null(nullable), RuntimeValue{uint64_t{0}});
    const AsyncOperator positiveOp = delayOperator(RuntimeValue{int64_t{20}}, RuntimeValue{uint64_t{1}});
    auto future = boost::asio::co_spawn( /// NOLINT(misc-include-cleaner) co_spawn is declared by public boost/asio/co_spawn.hpp.
        ioContext,
        invokeOnce(nullableOp, AsyncInputValues{}),
        boost::asio::use_future);
    auto positiveFuture = boost::asio::co_spawn( /// NOLINT(misc-include-cleaner) co_spawn is declared by public boost/asio/co_spawn.hpp.
        ioContext,
        invokeOnce(positiveOp, AsyncInputValues{}),
        boost::asio::use_future);
    ioContext.run();
    const auto result = future.get();
    ASSERT_TRUE(result);
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ((*result)[0].getDataType(), nullable);
    EXPECT_TRUE((*result)[0].isNull());
    const auto positiveResult = positiveFuture.get();
    ASSERT_TRUE(positiveResult);
    EXPECT_EQ((*positiveResult)[0].get<int64_t>(), 20);

    AsyncExecutionContext context;
    const auto prepared = prepareDelay(context, SharedRuntimeValues::make(int64_t{9}, uint64_t{0})).value();
    EXPECT_EQ(prepared->getMaxRetries(), size_t{0});
    for (int attempt = 0; attempt < 2; ++attempt)
    {
        boost::asio::io_context retryIo;
        auto attemptFuture = boost::asio::co_spawn(retryIo, runAttempt(prepared.get()), boost::asio::use_future);
        retryIo.run();
        const auto attemptValues = attemptFuture.get().value();
        EXPECT_EQ(attemptValues[0].get<int64_t>(), 9);
    }
}

TEST(AsyncDelayFunctionTest, RejectsInvalidConstantDelayOptions)
{
    const auto one = ConstantValueLogicalFunction{integer, "1"};
    const Schema<Field, Unordered> schema{};
    const auto invalidValue
        = delayCall({ConstantValueLogicalFunction{DataType{DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE}, "256"}, one});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(invalidValue.withInferredDataType(schema)), ErrorCode::InvalidLiteral);
    const auto negativeMillis = delayCall({one, ConstantValueLogicalFunction{integer, "-1"}});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(negativeMillis.withInferredDataType(schema)), ErrorCode::InvalidLiteral);
    const auto unrepresentableMillis = delayCall(
        {one, ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}, "18446744073709551615"}});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(unrepresentableMillis.withInferredDataType(schema)), ErrorCode::InvalidLiteral);
    const auto nullableMillis
        = delayCall({one, ConstantValueLogicalFunction{DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}, "2"}});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(nullableMillis.withInferredDataType(schema)), ErrorCode::DifferentFieldTypeExpected);
    const auto floatMillis
        = delayCall({one, ConstantValueLogicalFunction{DataType{DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE}, "1.5"}});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(floatMillis.withInferredDataType(schema)), ErrorCode::DifferentFieldTypeExpected);
}

TEST(AsyncDelayFunctionTest, DynamicPreparationRejectsInvalidDurationsAndWireDeserializationChecksTypes)
{
    for (const auto& millis :
         {RuntimeValue{int64_t{-1}}, RuntimeValue{std::numeric_limits<int64_t>::max()}, RuntimeValue{std::numeric_limits<uint64_t>::max()}})
    {
        AsyncExecutionContext context;
        const auto result = prepareDelay(context, SharedRuntimeValues{RuntimeValue{int64_t{7}}, millis});
        ASSERT_FALSE(result);
        EXPECT_EQ(result.error().code(), ErrorCode::ArithmeticalError);
    }

    struct RawDelayWire
    {
        AsyncInputAccessor valueInput;
        AsyncInputAccessor millisInput;
    };

    const auto malformedWire = ReflectionContext{}.reflect(
        RawDelayWire{
            .valueInput = AsyncInputAccessor{RuntimeValue{int64_t{7}}},
            .millisInput = AsyncInputAccessor{RuntimeValue{std::string{"bad"}}}});
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(ReflectionContext{}.unreflect<AsyncDelayAsyncOperator>(malformedWire)), ErrorCode::CannotDeserialize);
}

TEST(AsyncDelayFunctionTest, CancellationIsReturnedAsAsyncError)
{
    boost::asio::io_context ioContext;
    AsyncExecutionContext context;
    auto prepared = prepareDelay(context, SharedRuntimeValues::make(int64_t{42}, uint64_t{1000})).value();
    boost::asio::cancellation_signal cancellation;
    boost::asio::steady_timer stop{ioContext, std::chrono::milliseconds{1}};
    stop.async_wait([&](const auto&) { cancellation.emit(boost::asio::cancellation_type::terminal); });
    auto future = boost::asio::co_spawn( /// NOLINT(misc-include-cleaner) co_spawn is declared by public boost/asio/co_spawn.hpp.
        ioContext,
        runAttempt(prepared.get()),
        boost::asio::bind_cancellation_slot(cancellation.slot(), boost::asio::use_future));
    ioContext.run();
    const auto outcome = future.get();
    ASSERT_FALSE(outcome);
    EXPECT_FALSE(outcome.error().retryable);
    EXPECT_NE(std::string{outcome.error().exception.what()}.find("Async operation cancelled"), std::string::npos);
}
}

/// NOLINTEND(readability-magic-numbers)
