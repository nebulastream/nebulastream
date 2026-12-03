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
/// NOLINTBEGIN(readability-magic-numbers,cppcoreguidelines-avoid-capturing-lambda-coroutines)
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <exception>
#include <expected>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/AsyncTestOperator.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp>
#include <boost/asio/error.hpp>
#include <boost/asio/experimental/awaitable_operators.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; checker misses direct type use
#include <gtest/gtest.h>
#include <AsyncGraphExecution.hpp>
#include <ErrorHandling.hpp>
#include <SharedAsyncResult.hpp>

namespace NES
{
namespace
{
namespace asio = boost::asio;
using namespace std::chrono_literals;
/// NOLINTNEXTLINE(misc-unused-using-decls) required to find Asio's coroutine operator overloads
using asio::experimental::awaitable_operators::operator&&;
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const DataType INTEGER{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};

using Outcome = AsyncResult<SharedRuntimeValues>;

asio::awaitable<Outcome> observe(asio::awaitable<AsyncResult<SharedRuntimeValues>> operation)
{
#ifndef __clang_analyzer__
    co_await asio::this_coro::throw_if_cancelled(false);
#endif
    co_return co_await std::move(operation);
}

const SharedRuntimeValues& successValues(const Outcome& outcome)
{
    EXPECT_TRUE(outcome);
    static const SharedRuntimeValues EmptyValues;
    return outcome ? *outcome : EmptyValues;
}

/// NOLINTNEXTLINE(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
boost::system::error_code errorCode(const Outcome& outcome)
{
    if (outcome)
    {
        return {};
    }
    switch (outcome.error().kind)
    {
        case AsyncError::Type::Cancelled:
            return asio::error::operation_aborted;
        case AsyncError::Type::TimedOut:
            return asio::error::timed_out;
        case AsyncError::Type::Permanent:
        case AsyncError::Type::Retryable:
            return asio::error::fault;
    }
    return asio::error::fault;
}

asio::awaitable<boost::system::error_code> pause(const std::chrono::milliseconds duration)
{
#ifdef __clang_analyzer__
    static_cast<void>(duration);
    co_return boost::system::error_code{};
#else
    asio::steady_timer timer{co_await asio::this_coro::executor, duration};
    boost::system::error_code error;
    co_await timer.async_wait(asio::redirect_error(asio::use_awaitable, error));
    co_return error;
#endif
}

asio::awaitable<int> after(const std::chrono::milliseconds delay, std::function<void()> action)
{
#ifndef __clang_analyzer__
    co_await asio::this_coro::throw_if_cancelled(false);
#endif
    co_await pause(delay);
    action();
    co_return 0;
}

template <typename Body>
void run(Body body)
{
    asio::io_context context;
    auto executor = asio::make_strand(context);
    const auto entry = [&]() -> asio::awaitable<void>
    {
#ifndef __clang_analyzer__
        co_await asio::this_coro::throw_if_cancelled(false);
#endif
        co_await body(executor);
    };
    /// body remains alive while a coroutine lambda uses its captures.
    auto result = asio::co_spawn(executor, entry(), asio::use_future);
    context.run();
    result.get();
}

AsyncCall::Ptr makeCall(
    AsyncCallGraphBuilder& builder, std::string label, std::vector<DataType> resultTypes, std::vector<AsyncInputAccessor> accessors = {})
{
    std::vector<AsyncCall::Ptr> dependencies;
    for (const auto& accessor : accessors)
    {
        if (auto producer = accessor.getProducer(); producer && std::ranges::find(dependencies, producer) == dependencies.end())
        {
            dependencies.push_back(std::move(producer));
        }
    }
    return builder.call(makeAsyncTestOperator(std::move(label), std::move(resultTypes), 0, std::move(accessors)), std::move(dependencies));
}

AsyncGraphExecution::ReadInput noInputs()
{
    return [](const InputFieldReference&) -> RuntimeValue
    {
        ADD_FAILURE() << "Unexpected input requested from a graph with no inputs";
        return RuntimeValue{int64_t{0}};
    };
}
}

TEST(SharedAsyncResultTest, LazyProducerRunsOnceAndAllSubscribersIncludingLateOnesKeepTheValue)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            int calls = 0;
            auto value = std::make_shared<SharedAsyncResult>(
                executor,
                [&]() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    ++calls;
                    /// NOLINTNEXTLINE(misc-include-cleaner) chrono literals are declared by the public <chrono> header.
                    co_await pause(5ms);
                    co_return SharedRuntimeValues::make(std::string{"a\0b", 3});
                });
            EXPECT_EQ(calls, 0);
            EXPECT_FALSE(value->finished());
            auto [first, second] = co_await (observe(value->get()) && observe(value->get()));
            EXPECT_EQ(calls, 1);
            EXPECT_TRUE(value->finished());
            EXPECT_EQ(successValues(first)[0].get<std::string_view>(), std::string_view("a\0b", 3));
            EXPECT_EQ(successValues(second)[0].get<std::string_view>(), std::string_view("a\0b", 3));
            const auto late = co_await value->get();
            EXPECT_EQ(successValues(late)[0].get<std::string_view>(), std::string_view("a\0b", 3));
        });
}

/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(SharedAsyncResultTest, SpawnDefaultValueOnProducerFailureIsNeverPublishedAsEmptySuccess)
{
    for (const bool synchronousFailure : {false, true})
    {
        asio::io_context context;
        const auto executor = asio::make_strand(context);
        int calls = 0;
        int completions = 0;
        auto value = std::make_shared<SharedAsyncResult>(
            executor,
            [&]() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
            {
                ++calls;
                if (synchronousFailure)
                {
                    throw CannotReadFromSource("synchronous producer failure");
                }
                return []() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    /// NOLINTNEXTLINE(misc-include-cleaner) chrono literals are declared by the public <chrono> header.
                    co_await pause(1ms);
                    co_return std::unexpected(
                        AsyncError{.exception = IOError("asynchronous producer failure"), .kind = AsyncError::Type::Permanent});
                }();
            });
        const auto completed = [&](std::exception_ptr exception, AsyncResult<SharedRuntimeValues> result)
        {
            ++completions;
            EXPECT_TRUE(exception || !result);
            /// An operational failure is an expected error, never a default-empty success.
            EXPECT_FALSE(result);
            if (result)
            {
                EXPECT_TRUE(result->empty());
            }
        };
        asio::co_spawn(executor, observe(value->get()), completed);
        asio::co_spawn(executor, observe(value->get()), completed);
        context.run();
        EXPECT_EQ(completions, 2);
        EXPECT_EQ(calls, 1);
        context.restart();
        asio::co_spawn(executor, observe(value->get()), completed);
        context.run();
        EXPECT_EQ(completions, 3);
        EXPECT_EQ(calls, 1);
    }
}

/// NOLINTEND(misc-include-cleaner)

TEST(SharedAsyncResultTest, ImmediateCompletionCannotLoseTheWakeup)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            for (int repeat = 0; repeat < 50; ++repeat)
            {
                auto value = std::make_shared<SharedAsyncResult>(
                    executor,
                    []() -> asio::awaitable<AsyncResult<SharedRuntimeValues>> { co_return SharedRuntimeValues::make(int64_t{42}); });
                auto [first, second] = co_await (observe(value->get()) && observe(value->get()));
                EXPECT_EQ(successValues(first)[0].get<int64_t>(), 42);
                EXPECT_EQ(successValues(second)[0].get<int64_t>(), 42);
            }
        });
}

/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(SharedAsyncResultTest, CancellingOneSubscriberDoesNotCancelTheSharedProducer)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::cancellation_signal cancelWaiter;
            int calls = 0;
            auto value = std::make_shared<SharedAsyncResult>(
                executor,
                [&]() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    ++calls;
                    co_await pause(30ms);
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            auto firstWait
                = asio::co_spawn(executor, observe(value->get()), asio::bind_cancellation_slot(cancelWaiter.slot(), asio::use_awaitable));
            auto [first, second, cancelled] = co_await (
                observe(std::move(firstWait)) && observe(value->get())
                && after(2ms, [&] { cancelWaiter.emit(asio::cancellation_type::terminal); }));
            EXPECT_EQ(errorCode(first), asio::error::operation_aborted);
            EXPECT_EQ(successValues(second)[0].get<int64_t>(), 42);
            EXPECT_EQ(calls, 1);
        });
}

/// NOLINTEND(misc-include-cleaner)

TEST(SharedAsyncResultTest, OwnerCancellationStopsProducerAndWakesAllSubscribers)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            auto value = std::make_shared<SharedAsyncResult>(
                executor,
                []() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    /// NOLINTNEXTLINE(misc-include-cleaner) chrono literals are declared by the public <chrono> header.
                    const auto error = co_await pause(10min);
                    if (error == asio::error::operation_aborted)
                    {
                        co_return std::unexpected(AsyncError::cancelled());
                    }
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            auto [first, second, cancelled]
                = co_await (observe(value->get()) && observe(value->get()) && after(2ms, [value] { value->cancel(); }));
            EXPECT_EQ(errorCode(first), asio::error::operation_aborted);
            EXPECT_EQ(errorCode(second), asio::error::operation_aborted);
            EXPECT_TRUE(value->finished());
            co_await value->join();
        });
}

TEST(SharedAsyncResultTest, AlreadyCancelledWaiterDoesNotStartProducerEvenWhenAutomaticThrowsAreDisabled)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            int calls = 0;
            asio::cancellation_signal cancelWaiter;
            auto value = std::make_shared<SharedAsyncResult>(
                executor,
                [&]() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    ++calls;
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            const auto waiter = [&]() -> asio::awaitable<Outcome>
            {
#ifndef __clang_analyzer__
                co_await asio::this_coro::throw_if_cancelled(false);
#endif
                cancelWaiter.emit(asio::cancellation_type::terminal);
                co_return co_await observe(value->get());
            };
            const auto outcome
                = co_await asio::co_spawn(executor, waiter(), asio::bind_cancellation_slot(cancelWaiter.slot(), asio::use_awaitable));
            EXPECT_EQ(errorCode(outcome), asio::error::operation_aborted);
            EXPECT_EQ(calls, 0);
            const auto other = co_await value->get();
            EXPECT_EQ(successValues(other)[0].get<int64_t>(), 42);
            EXPECT_EQ(calls, 1);
        });
}

TEST(SharedAsyncResultTest, CancelBeforeStartDoesNotRunProducer)
{
    run(
        [](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            int calls = 0;
            auto value = std::make_shared<SharedAsyncResult>(
                executor,
                [&]() -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    ++calls;
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            value->cancel();
            const auto cancelled = co_await observe(value->get());
            EXPECT_EQ(errorCode(cancelled), asio::error::operation_aborted);
            EXPECT_EQ(calls, 0);
        });
}

/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(AsyncGraphExecutionTest, DiamondUsesOneInvocationAndSelectsTypedOutputs)
{
    AsyncCallGraphBuilder builder{{}};
    const auto producer
        = makeCall(builder, "Producer", {INTEGER, INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{RuntimeValue{int64_t{42}}}});
    const auto left = makeCall(builder, "Left", {INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{producer->output(0)}});
    const auto right = makeCall(builder, "Right", {INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{producer->output(1)}});
    const auto root = makeCall(
        builder,
        "Root",
        {INTEGER, INTEGER},
        std::vector<AsyncInputAccessor>{AsyncInputAccessor{left->output(0)}, AsyncInputAccessor{right->output(0)}});
    builder.exportOutput(root->output(0), QualifiedIdentifier::parse("LEFT"));
    builder.exportOutput(root->output(1), QualifiedIdentifier::parse("RIGHT"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::steady_timer gate{executor, std::chrono::steady_clock::time_point::max()};
            std::unordered_map<std::string, int> counts;
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [&](AsyncCall::Ptr node, AsyncRowHandle row) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    const auto arguments = readAsyncTestAccessors(node, row);
                    ++counts[node->getFunctionType()];
                    if (node->getFunctionType() == "Producer")
                    {
                        co_return SharedRuntimeValues::make(int64_t{42}, int64_t{7});
                    }
                    if (node->getFunctionType() == "Left")
                    {
                        boost::system::error_code ignored;
                        co_await gate.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
                        co_return SharedRuntimeValues::make(arguments[0].view().get<int64_t>() + 1);
                    }
                    if (node->getFunctionType() == "Right")
                    {
                        gate.expires_at(std::chrono::steady_clock::now());
                        co_return SharedRuntimeValues::make(arguments[0].view().get<int64_t>() + 2);
                    }
                    co_return arguments;
                });
            const auto output = co_await execution->run();
            EXPECT_EQ(successValues(output)[0].get<int64_t>(), 43);
            EXPECT_EQ(successValues(output)[1].get<int64_t>(), 9);
            EXPECT_EQ(counts["Producer"], 1);
            EXPECT_EQ(counts["Left"], 1);
            EXPECT_EQ(counts["Right"], 1);
            EXPECT_EQ(counts["Root"], 1);
        });
}

/// NOLINTEND(misc-include-cleaner)

TEST(AsyncGraphExecutionTest, ChainedValuesRetainTheProducersDeclaredNullability)
{
    const DataType nullable{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
    AsyncCallGraphBuilder builder{{}};
    const auto producer = makeCall(builder, "Producer", {nullable}, std::vector<AsyncInputAccessor>{});
    const auto consumer
        = makeCall(builder, "Consumer", {INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{producer->output(0)}});
    builder.exportOutput(consumer->output(0), QualifiedIdentifier::parse("OUT"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph, nullable](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [nullable](AsyncCall::Ptr node, AsyncRowHandle row) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    const auto arguments = readAsyncTestAccessors(node, row);
                    if (node->getFunctionType() == "Producer")
                    {
                        co_return SharedRuntimeValues::make(RuntimeValue{nullable, int64_t{42}});
                    }
                    EXPECT_EQ(arguments[0].getDataType(), nullable);
                    EXPECT_FALSE(arguments[0].isNull());
                    co_return SharedRuntimeValues::make(arguments[0].view().get<int64_t>());
                });
            const auto result = co_await execution->run();
            EXPECT_EQ(successValues(result)[0].getDataType(), INTEGER);
            EXPECT_EQ(successValues(result)[0].get<int64_t>(), 42);
        });
}

TEST(AsyncGraphExecutionTest, ConsumerDoesNotWaitForAnUnrelatedRoot)
{
    AsyncCallGraphBuilder builder{{}};
    const auto fast = makeCall(builder, "Fast", {INTEGER}, std::vector<AsyncInputAccessor>{});
    const auto dependent = makeCall(builder, "Dependent", {INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{fast->output(0)}});
    const auto unrelated = makeCall(builder, "Unrelated", {INTEGER}, std::vector<AsyncInputAccessor>{});
    builder.exportOutput(dependent->output(0), QualifiedIdentifier::parse("A"));
    builder.exportOutput(unrelated->output(0), QualifiedIdentifier::parse("B"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::steady_timer gate{executor, std::chrono::steady_clock::time_point::max()};
            bool dependentRan = false;
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [&](AsyncCall::Ptr node, AsyncRowHandle row) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    const auto arguments = readAsyncTestAccessors(node, row);
                    if (node->getFunctionType() == "Fast")
                    {
                        co_await pause(1ms);
                        co_return SharedRuntimeValues::make(int64_t{1});
                    }
                    if (node->getFunctionType() == "Dependent")
                    {
                        dependentRan = true;
                        gate.expires_at(std::chrono::steady_clock::now());
                        co_return arguments;
                    }
                    boost::system::error_code ignored;
                    co_await gate.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
                    EXPECT_TRUE(dependentRan);
                    co_return SharedRuntimeValues::make(int64_t{2});
                });
            const auto result = co_await execution->run();
            EXPECT_EQ(successValues(result).size(), 2);
        });
}

/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(AsyncGraphExecutionTest, EmptyGraphCompletesSuccessfully)
{
    AsyncCallGraphBuilder builder{{}};
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::cancellation_signal stop;
            const auto body = [&]() -> asio::awaitable<void>
            {
#ifndef __clang_analyzer__
                co_await asio::this_coro::throw_if_cancelled(false);
#endif
                auto execution = std::make_shared<AsyncGraphExecution>(
                    executor,
                    graph,
                    noInputs(),
                    [](AsyncCall::Ptr, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                    {
                        ADD_FAILURE() << "An empty graph must not invoke any function";
                        co_return SharedRuntimeValues::make();
                    });
                const auto result = co_await execution->run();
                EXPECT_TRUE(successValues(result).empty());
                stop.emit(asio::cancellation_type::terminal);
#ifndef __clang_analyzer__
                const auto state = co_await asio::this_coro::cancellation_state;
                EXPECT_NE(state.cancelled(), asio::cancellation_type::none);
#endif
            };
            co_await asio::co_spawn(executor, body(), asio::bind_cancellation_slot(stop.slot(), asio::use_awaitable));
        });
}

TEST(AsyncGraphExecutionTest, RequiredMultiOutputCallExecutesOncePerRowWhenNoOutputsAreExported)
{
    AsyncCallGraphBuilder builder{{}};
    const auto call
        = makeCall(builder, "Effect", {INTEGER, INTEGER}, std::vector<AsyncInputAccessor>{AsyncInputAccessor{RuntimeValue{int64_t{5}}}});
    builder.require(call);
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    EXPECT_TRUE(graph->getOutputs().empty());
    ASSERT_EQ(graph->getRequiredCalls().size(), 1);
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            int invocations = 0;
            for (int row = 0; row < 2; ++row)
            {
                auto execution = std::make_shared<AsyncGraphExecution>(
                    executor,
                    graph,
                    noInputs(),
                    [&](AsyncCall::Ptr node, AsyncRowHandle handle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                    {
                        ++invocations;
                        const auto arguments = readAsyncTestAccessors(node, handle);
                        EXPECT_EQ(arguments.size(), 1);
                        EXPECT_EQ(arguments[0].view().get<int64_t>(), 5);
                        co_return SharedRuntimeValues::make(int64_t{5}, int64_t{9});
                    });
                const auto outcome = co_await execution->run();
                EXPECT_TRUE(successValues(outcome).empty());
            }
            EXPECT_EQ(invocations, 2);
        });
}

TEST(AsyncGraphExecutionTest, CancellationWithoutAutomaticThrowsDoesNotReturnSuccess)
{
    AsyncCallGraphBuilder builder{{}};
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::cancellation_signal stop;
            const auto body = [&]() -> asio::awaitable<void>
            {
#ifndef __clang_analyzer__
                co_await asio::this_coro::throw_if_cancelled(false);
#endif
                stop.emit(asio::cancellation_type::terminal);
                auto execution = std::make_shared<AsyncGraphExecution>(
                    executor,
                    graph,
                    noInputs(),
                    [](AsyncCall::Ptr, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                    { co_return SharedRuntimeValues::make(); });
                const auto outcome = co_await observe(execution->run());
                EXPECT_EQ(errorCode(outcome), asio::error::operation_aborted);
#ifndef __clang_analyzer__
                EXPECT_FALSE(co_await asio::this_coro::throw_if_cancelled());
#endif
            };
            co_await asio::co_spawn(executor, body(), asio::bind_cancellation_slot(stop.slot(), asio::use_awaitable));
        });
}

/// NOLINTEND(misc-include-cleaner)

TEST(AsyncGraphExecutionTest, FailureCancelsAndDrainsUnrelatedWorkAndPreservesTheInitiatingError)
{
    AsyncCallGraphBuilder builder{{}};
    const auto bad = makeCall(builder, "Bad", {INTEGER}, std::vector<AsyncInputAccessor>{});
    const auto slow = makeCall(builder, "Slow", {INTEGER}, std::vector<AsyncInputAccessor>{});
    builder.exportOutput(bad->output(0), QualifiedIdentifier::parse("BAD"));
    builder.exportOutput(slow->output(0), QualifiedIdentifier::parse("SLOW"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::steady_timer started{executor, std::chrono::steady_clock::time_point::max()};
            bool slowRunning = false;
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [&](AsyncCall::Ptr node, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    if (node->getFunctionType() == "Bad")
                    {
                        boost::system::error_code ignored;
                        co_await started.async_wait(asio::redirect_error(asio::use_awaitable, ignored));
                        co_return std::unexpected(
                            AsyncError{.exception = CannotReadFromSource("initiating failure"), .kind = AsyncError::Type::Permanent});
                    }
                    slowRunning = true;
                    started.expires_at(std::chrono::steady_clock::now());
                    const auto error = co_await pause(10min);
                    slowRunning = false;
                    if (error == asio::error::operation_aborted)
                    {
                        co_return std::unexpected(AsyncError::cancelled());
                    }
                    co_return SharedRuntimeValues::make(int64_t{1});
                });
            const auto outcome = co_await observe(execution->run());
            EXPECT_FALSE(outcome);
            if (outcome)
            {
                co_return;
            }
            EXPECT_EQ(outcome.error().kind, AsyncError::Type::Permanent);
            EXPECT_NE(std::string{outcome.error().exception.what()}.find("initiating failure"), std::string::npos);
            EXPECT_FALSE(slowRunning);
        });
}

TEST(AsyncGraphExecutionTest, ExecutionStateIsPerRowNotPerPlanAndEqualNodesAreNotImplicitlyMerged)
{
    AsyncCallGraphBuilder builder{{}};
    const auto first = makeCall(builder, "Same", {INTEGER}, std::vector<AsyncInputAccessor>{});
    const auto second = makeCall(builder, "Same", {INTEGER}, std::vector<AsyncInputAccessor>{});
    builder.exportOutput(first->output(0), QualifiedIdentifier::parse("A"));
    builder.exportOutput(second->output(0), QualifiedIdentifier::parse("B"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            int invocations = 0;
            auto invoke = [&](AsyncCall::Ptr, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
            {
                ++invocations;
                co_return SharedRuntimeValues::make(int64_t{invocations});
            };
            auto firstRow = std::make_shared<AsyncGraphExecution>(executor, graph, noInputs(), invoke);
            auto secondRow = std::make_shared<AsyncGraphExecution>(executor, graph, noInputs(), invoke);
            auto [firstResult, secondResult] = co_await (observe(firstRow->run()) && observe(secondRow->run()));
            EXPECT_EQ(invocations, 4);
            EXPECT_NE(successValues(firstResult)[0].get<int64_t>(), successValues(firstResult)[1].get<int64_t>());
            EXPECT_NE(successValues(firstResult)[0].get<int64_t>(), successValues(secondResult)[0].get<int64_t>());
        });
}

TEST(AsyncGraphExecutionTest, CancellingTheRootWaitAlsoCancelsAndDrainsItsOwnedGraph)
{
    AsyncCallGraphBuilder builder{{}};
    const auto producer = makeCall(builder, "Producer", {INTEGER}, std::vector<AsyncInputAccessor>{});
    builder.exportOutput(producer->output(0), QualifiedIdentifier::parse("OUT"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            asio::cancellation_signal stopRow;
            bool active = false;
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [&](AsyncCall::Ptr, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    active = true;
                    const auto error = co_await pause(10min);
                    active = false;
                    if (error == asio::error::operation_aborted)
                    {
                        co_return std::unexpected(AsyncError::cancelled());
                    }
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            auto root
                = asio::co_spawn(executor, observe(execution->run()), asio::bind_cancellation_slot(stopRow.slot(), asio::use_awaitable));
            const auto result = co_await (observe(std::move(root)) && after(2ms, [&] { stopRow.emit(asio::cancellation_type::terminal); }));
            EXPECT_EQ(errorCode(std::get<0>(result)), asio::error::operation_aborted);
            EXPECT_FALSE(active);
        });
}

TEST(AsyncGraphExecutionTest, RowCancellationDrainsAllProducersBeforeReturning)
{
    AsyncCallGraphBuilder builder{{}};
    const auto producer = makeCall(builder, "Producer", {INTEGER}, std::vector<AsyncInputAccessor>{});
    builder.exportOutput(producer->output(0), QualifiedIdentifier::parse("OUT"));
    const auto graph = std::make_shared<const AsyncCallGraph>(builder.build());
    run(
        [graph](SharedAsyncResult::Strand executor) -> asio::awaitable<void>
        {
            bool active = false;
            auto execution = std::make_shared<AsyncGraphExecution>(
                executor,
                graph,
                noInputs(),
                [&](AsyncCall::Ptr, AsyncRowHandle) -> asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    active = true;
                    const auto error = co_await pause(10min);
                    active = false;
                    if (error == asio::error::operation_aborted)
                    {
                        co_return std::unexpected(AsyncError::cancelled());
                    }
                    co_return SharedRuntimeValues::make(int64_t{42});
                });
            const auto result = co_await (observe(execution->run()) && after(2ms, [execution] { execution->cancel(); }));
            EXPECT_EQ(errorCode(std::get<0>(result)), asio::error::operation_aborted);
            EXPECT_FALSE(active);
        });
}

}

/// NOLINTEND(readability-magic-numbers,cppcoreguidelines-avoid-capturing-lambda-coroutines)
