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
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncOperatorReflection.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio provider; cleaner misattributes co_spawn.
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/asio/use_future.hpp>
#include <gtest/gtest.h>
#include <AsyncTestOperator.hpp>

/// NOLINTBEGIN(bugprone-unchecked-optional-access) GoogleTest fatal assertions guard optional reads
namespace NES
{
namespace
{
boost::asio::awaitable<SharedRuntimeValues> echoAfterSuspension(SharedRuntimeValues values)
{
    const auto borrowed = values[0].get<std::string_view>();
    boost::asio::steady_timer timer{co_await boost::asio::this_coro::executor, std::chrono::milliseconds{1}};
    co_await timer.async_wait(boost::asio::use_awaitable);
    co_return SharedRuntimeValues::make(borrowed, values[1].toOwned());
}

struct EchoStats
{
    size_t attempts = 0;
    size_t preparations = 0;
};

struct EchoOperator
{
    struct Prepared final : PreparedAsyncCall
    {
        Prepared(std::shared_ptr<EchoStats> stats, SharedRuntimeValues arguments, size_t retries)
            : PreparedAsyncCall(retries), stats(std::move(stats)), arguments(std::move(arguments))
        {
        }

        Prepared(const Prepared&) = delete;
        Prepared& operator=(const Prepared&) = delete;
        Prepared(Prepared&&) = delete;
        Prepared& operator=(Prepared&&) = delete;
        ~Prepared() override = default;

        boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override
        {
            ++stats->attempts;
            co_return co_await echoAfterSuspension(arguments);
        }

        std::shared_ptr<EchoStats> stats;
        SharedRuntimeValues arguments;
    };

    std::shared_ptr<EchoStats> stats = std::make_shared<EchoStats>();
    size_t retryPolicy = 4;
    std::vector<AsyncInputAccessor> inputs;

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static) implements the operator interface
    [[nodiscard]] std::string_view getType() const { return "TEST_ECHO"; }

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static) implements the operator interface
    [[nodiscard]] Schema<UnqualifiedUnboundField, Ordered> getWrittenFields() const { return {}; }

    [[nodiscard]] EchoOperator withValues(const SharedRuntimeValues& values) const
    {
        auto result = *this;
        result.inputs.clear();
        for (size_t index = 0; index < values.size(); ++index)
        {
            result.inputs.emplace_back(values[index].toOwned());
        }
        return result;
    }

    [[nodiscard]] std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
    prepare(AsyncExecutionContext& context, const AsyncInputValues& rowInputs) const
    {
        ++context.getSlotState<size_t>();
        ++stats->preparations;
        std::vector<RuntimeValue> values;
        values.reserve(inputs.size());
        for (const auto& input : inputs)
        {
            values.push_back(input(rowInputs));
        }
        return std::make_unique<Prepared>(stats, SharedRuntimeValues{std::move(values)}, retryPolicy);
    }
};
}

TEST(SharedRuntimeValuesTest, CopyAndMoveRetainSmallLargeAndBinaryPayloads)
{
    for (const auto& text : {std::string{"short"}, std::string(8192, 'x'), std::string{"a\0b", 3}})
    {
        auto original = SharedRuntimeValues::make(text, uint64_t{42});
        auto retained = original;
        original = SharedRuntimeValues::make();
        auto moved = std::move(retained);
        EXPECT_EQ(moved[0].get<std::string_view>(), text);
        EXPECT_EQ(moved[1].get<uint64_t>(), 42);
    }
}

/// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
TEST(SharedRuntimeValuesTest, PreparationOwnsArgumentsAndFixesRetryMetadata)
{
    struct DefaultPrepared final : PreparedAsyncCall
    {
        boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override { co_return SharedRuntimeValues{}; }
    };

    EXPECT_EQ(DefaultPrepared{}.getMaxRetries(), size_t{0});

    EchoOperator concrete;
    AsyncExecutionContext executionContext;
    auto arguments = SharedRuntimeValues::make(std::string{"retained"}, uint64_t{42});
    const AsyncOperator op{concrete.withValues(arguments)};
    const auto prepared = op.prepare(executionContext, AsyncInputValues{});
    arguments = SharedRuntimeValues::make();
    EXPECT_EQ(concrete.stats->preparations, 1);
    ASSERT_TRUE(prepared);
    EXPECT_EQ((*prepared)->getMaxRetries(), size_t{4});
    concrete.retryPolicy = 0;
    EXPECT_EQ((*prepared)->getMaxRetries(), size_t{4});
    boost::asio::io_context context;
    const auto run = [](PreparedAsyncCall* const call) -> boost::asio::awaitable<void>
    {
#ifdef __clang_analyzer__
        static_cast<void>(call);
        co_return;
#else
        co_await boost::asio::this_coro::throw_if_cancelled(false);
        for (size_t attempt = 0; attempt < 2; ++attempt)
        {
            const auto result = co_await call->executeAttempt();
            EXPECT_TRUE(result);
            if (result)
            {
                EXPECT_EQ((*result)[0].get<std::string_view>(), "retained");
                EXPECT_EQ((*result)[1].get<uint64_t>(), 42);
            }
        }
#endif
    };
    auto result = boost::asio::co_spawn(context, run(prepared->get()), boost::asio::use_future);
    context.run();
    result.get();
    EXPECT_EQ(concrete.stats->preparations, 1);
    EXPECT_EQ(concrete.stats->attempts, 2);
    const auto zeroRetry = AsyncOperator{concrete}.prepare(executionContext, AsyncInputValues{});
    ASSERT_TRUE(zeroRetry);
    EXPECT_EQ((*zeroRetry)->getMaxRetries(), size_t{0});
}

/// NOLINTEND(misc-include-cleaner)

TEST(SharedRuntimeValuesTest, EmptyAndTypedNullAreDifferent)
{
    static_assert(std::is_default_constructible_v<SharedRuntimeValues>);
    const SharedRuntimeValues empty;
    EXPECT_TRUE(empty.empty());
    EXPECT_EQ(empty.size(), 0);
    EXPECT_TRUE(SharedRuntimeValues::make().empty());
    const auto& copy = empty;
    auto moved = copy;
    const auto retained = std::move(moved);
    EXPECT_TRUE(retained.empty());
    const DataType nullable{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
    const auto values = SharedRuntimeValues::make(RuntimeValue::null(nullable));
    EXPECT_EQ(values.size(), 1);
    EXPECT_TRUE(values[0].isNull());
    EXPECT_EQ(values[0].getDataType(), nullable);
}

TEST(AsyncOperatorReflectionTest, PreservesTypedNativeConfigThroughUnreflection)
{
    const DataType integer{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};
    auto erased = makeAsyncTestOperator("TypedConfigTest", {integer}, 501);
    auto typed = erased.getAs<AsyncTestOperatorConfig>();
    const ReflectionContext reflection;
    const auto restored = reflection.unreflect<TypedAsyncOperator<AsyncTestOperatorConfig>>(reflection.reflect(typed));
    EXPECT_EQ(restored->label, "TypedConfigTest");
    EXPECT_EQ(restored->marker, 501);
    EXPECT_EQ(restored->resultTypes, std::vector<DataType>{integer});
}

TEST(AsyncExecutionContextTest, ConstructsMoveOnlyNonDefaultStateOnceAndMovesItsIdentity)
{
    struct State
    {
        explicit State(std::unique_ptr<int> value) : value(std::move(value)) { }

        State(const State&) = delete;
        State& operator=(const State&) = delete;
        State(State&&) = delete;
        State& operator=(State&&) = delete;
        ~State() = default;

        std::unique_ptr<int> value;
    };

    AsyncExecutionContext context;
    auto& first = context.getSlotState<State>(std::make_unique<int>(17));
    const State* const identity = &first;
    auto& reused = context.getSlotState<State>(std::make_unique<int>(29));
    EXPECT_EQ(&reused, identity);
    EXPECT_EQ(*reused.value, 17);
    AsyncExecutionContext moved{std::move(context)};
    auto& retained = moved.getSlotState<State>(std::make_unique<int>(31));
    EXPECT_EQ(&retained, identity);
    EXPECT_EQ(*retained.value, 17);
}

TEST(AsyncExecutionContextTest, SlotAndOperatorScopesHaveIndependentStableIdentity)
{
    struct State
    {
        State(int value, int& destructions) : value(value), destructions(destructions) { }

        State(const State&) = delete;
        State& operator=(const State&) = delete;
        State(State&&) = delete;
        State& operator=(State&&) = delete;

        ~State() { ++destructions; }

        int value;
        int& destructions;
    };

    int operatorDestructions = 0;
    int slotDestructions = 0;
    int unrelatedDestructions = 0;
    AsyncExecutionContext original;
    AsyncExecutionContext unrelated;
    auto sibling = original.createSlotContext();
    auto prepared = original.createSlotContext();
    auto unrelatedSlot = unrelated.createSlotContext();
    auto& slot = original.getSlotState<State>(1, slotDestructions);
    auto& siblingSlot = sibling.getSlotState<State>(2, slotDestructions);
    auto& op = original.getOperatorState<State>(3, operatorDestructions);
    auto& siblingOp = sibling.getOperatorState<State>(4, operatorDestructions);
    auto& unrelatedOp = unrelated.getOperatorState<State>(7, unrelatedDestructions);
    EXPECT_NE(&slot, &siblingSlot);
    EXPECT_NE(&siblingSlot, &unrelatedSlot.getSlotState<State>(8, unrelatedDestructions));
    EXPECT_NE(&slot, &op);
    EXPECT_EQ(&op, &siblingOp);
    EXPECT_NE(&op, &unrelatedOp);
    EXPECT_EQ(siblingOp.value, 3);
    EXPECT_EQ(unrelatedOp.value, 7);
    EXPECT_EQ(sibling.getSlotState<State>(5, slotDestructions).value, 2);

    const State* const sharedIdentity = &siblingOp;
    original = AsyncExecutionContext{};
    EXPECT_EQ(operatorDestructions, 0);
    EXPECT_EQ(&sibling.getOperatorState<State>(6, operatorDestructions), sharedIdentity);
    EXPECT_EQ(siblingOp.value, 3);
    sibling = AsyncExecutionContext{};
    EXPECT_EQ(operatorDestructions, 0);
    prepared = AsyncExecutionContext{};
    EXPECT_EQ(operatorDestructions, 1);
}

TEST(AsyncExecutionContextTest, ConstructsSharedMoveOnlyStateOnceAcrossConcurrentSiblingAccess)
{
    struct State
    {
        State(std::atomic<int>& constructions, std::unique_ptr<int> initial) : value(std::move(initial)) { ++constructions; }

        std::unique_ptr<int> value;
        std::atomic<int> updates{0};
    };

    std::atomic<int> constructions{0};
    AsyncExecutionContext owner;
    std::vector<AsyncExecutionContext> siblings;
    siblings.reserve(12);
    for (int i = 0; i < 12; ++i)
    {
        siblings.push_back(owner.createSlotContext());
    }
    std::vector<std::thread> threads;
    threads.reserve(siblings.size());
    for (auto& sibling : siblings)
    {
        threads.emplace_back(
            [siblingContext = &sibling, &constructions]
            {
                auto& state = siblingContext->getOperatorState<State>(constructions, std::make_unique<int>(71));
                ++state.updates;
            });
    }
    for (auto& thread : threads)
    {
        thread.join();
    }
    auto& state = owner.getOperatorState<State>(constructions, std::make_unique<int>(99));
    EXPECT_EQ(constructions.load(), 1);
    EXPECT_EQ(*state.value, 71);
    EXPECT_EQ(state.updates.load(), 12);
}

TEST(AsyncExecutionContextTest, MoveAssignmentDestroysOldSlotBeforeItsOperatorOwner)
{
    std::vector<int> destructionOrder;

    struct OperatorState
    {
        explicit OperatorState(std::vector<int>& order) : order(order) { }

        OperatorState(const OperatorState&) = delete;
        OperatorState& operator=(const OperatorState&) = delete;
        OperatorState(OperatorState&&) = delete;
        OperatorState& operator=(OperatorState&&) = delete;

        ~OperatorState() { order.push_back(2); }

        std::vector<int>& order;
        int value = 41;
    };

    struct SlotState
    {
        SlotState(AsyncExecutionContext& owner, std::vector<int>& order) : owner(owner), order(order) { }

        SlotState(const SlotState&) = delete;
        SlotState& operator=(const SlotState&) = delete;
        SlotState(SlotState&&) = delete;
        SlotState& operator=(SlotState&&) = delete;

        ~SlotState()
        {
            EXPECT_EQ(owner.getOperatorState<OperatorState>(order).value, 41);
            order.push_back(1);
        }

        AsyncExecutionContext& owner;
        std::vector<int>& order;
    };

    AsyncExecutionContext destination;
    destination.getOperatorState<OperatorState>(destructionOrder);
    destination.getSlotState<SlotState>(destination, destructionOrder);
    destination = AsyncExecutionContext{};
    ASSERT_EQ(destructionOrder.size(), 2);
    EXPECT_EQ(destructionOrder[0], 1);
    EXPECT_EQ(destructionOrder[1], 2);
}

TEST(AsyncExecutionContextTest, SharedOperatorStateOutlivesItsContext)
{
    struct State
    {
        explicit State(int& destructions) : destructions(destructions) { }

        State(const State&) = delete;
        State& operator=(const State&) = delete;
        State(State&&) = delete;
        State& operator=(State&&) = delete;

        ~State() { ++destructions; }

        int& destructions;
    };

    int destructions = 0;
    std::shared_ptr<State> retained;
    {
        AsyncExecutionContext context;
        retained = context.getSharedOperatorState<State>(destructions);
    }
    EXPECT_EQ(destructions, 0);
    retained.reset();
    EXPECT_EQ(destructions, 1);
}

TEST(AsyncExecutionContextTest, SharedSlotStateRetainsOperatorDependencyAfterContextReplacement)
{
    struct OperatorState
    {
        explicit OperatorState(std::vector<int>& order) : order(order) { }

        OperatorState(const OperatorState&) = delete;
        OperatorState& operator=(const OperatorState&) = delete;
        OperatorState(OperatorState&&) = delete;
        OperatorState& operator=(OperatorState&&) = delete;

        ~OperatorState() { order.push_back(2); }

        std::vector<int>& order;
        int value = 41;
    };

    struct SlotState
    {
        SlotState(OperatorState& owner, std::vector<int>& order) : owner(owner), order(order) { }

        SlotState(const SlotState&) = delete;
        SlotState& operator=(const SlotState&) = delete;
        SlotState(SlotState&&) = delete;
        SlotState& operator=(SlotState&&) = delete;

        ~SlotState()
        {
            EXPECT_EQ(owner.value, 41);
            order.push_back(1);
        }

        OperatorState& owner;
        std::vector<int>& order;
    };

    std::vector<int> order;
    std::shared_ptr<SlotState> retained;
    {
        AsyncExecutionContext context;
        auto& owner = context.getOperatorState<OperatorState>(order);
        retained = context.getSharedSlotState<SlotState>(owner, order);
        context = AsyncExecutionContext{};
        EXPECT_TRUE(order.empty());
    }
    EXPECT_TRUE(order.empty());
    retained.reset();
    EXPECT_EQ(order, (std::vector<int>{1, 2}));
}
}

/// NOLINTEND(bugprone-unchecked-optional-access)
/// NOLINTEND(readability-magic-numbers)
