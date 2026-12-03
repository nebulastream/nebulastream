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
#include <AsyncGraphExecution.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <expected>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/RuntimeValue.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio provider; diagnostics misattribute co_spawn overloads.
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; diagnostics misattribute error_code.
#include <ErrorHandling.hpp>
#include <SharedAsyncResult.hpp>

namespace NES
{
namespace
{
struct WaitState
{
    WaitState(SharedAsyncResult::Strand strand, std::vector<SharedAsyncResult*> cells)
        : changed(std::move(strand)), cells(std::move(cells)), remaining(this->cells.size())
    {
        changed.expires_at(std::chrono::steady_clock::time_point::max());
        results.reserve(remaining);
    }

    void fail(AsyncError error)
    {
        if (!failure)
        {
            failure = std::move(error);
            for (auto* const cell : cells)
            {
                cell->cancel();
            }
        }
    }

    boost::asio::steady_timer changed;
    std::vector<SharedAsyncResult*> cells;
    size_t remaining;
    std::unordered_map<AsyncCall::Ptr, SharedRuntimeValues> results;
    std::optional<AsyncError> failure;
};
}

AsyncGraphExecution::AsyncGraphExecution(
    SharedAsyncResult::Strand executor, std::shared_ptr<const AsyncCallGraph> graph, ReadInputField readInputField, Invoke invoke)
    : executor(std::move(executor)), graph(std::move(graph)), readInputField(std::move(readInputField)), invoke(std::move(invoke))
{
}

void AsyncGraphExecution::cancel()
{
    PRECONDITION(executor.running_in_this_thread(), "Cancel graph execution on its strand");
    cancelled = true;
    for (auto& cell : cells | std::views::values)
    {
        cell.cancel();
    }
}

boost::asio::awaitable<AsyncResult<AsyncInputValues>> AsyncGraphExecution::awaitInputValues(const std::span<const AsyncCall::Ptr> producers)
{
    if (cancelled || (co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
    {
        co_return std::unexpected(AsyncError::cancelled());
    }
    if (producers.empty())
    {
        co_return graph->createInputValues(readInputField, {});
    }
    std::vector<SharedAsyncResult*> waitedCells;
    waitedCells.reserve(producers.size());
    for (const auto& producer : producers)
    {
        waitedCells.push_back(&cells.at(producer));
    }
    auto state = std::make_shared<WaitState>(executor, std::move(waitedCells));
    /// NOLINTBEGIN(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) i < producers.size() == state->cells.size()
    for (size_t i = 0; i < producers.size(); ++i)
    {
        const auto& producer = producers[i];
        boost::asio::co_spawn( /// NOLINT(misc-include-cleaner) Declared by the public boost/asio/co_spawn.hpp provider.
            executor,
            state->cells[i]->get(),
            [state, producer]([[maybe_unused]] const std::exception_ptr& exception, AsyncResult<SharedRuntimeValues> result)
            {
                INVARIANT(!exception, "Async coroutine threw an unhandled exception instead of returning AsyncError");
                if (result)
                {
                    state->results.emplace(producer, std::move(*result));
                }
                else
                {
                    state->fail(std::move(result.error()));
                }
                --state->remaining;
                state->changed.cancel();
            });
    }
    /// NOLINTEND(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access)
    while (state->remaining != 0U)
    {
        state->changed.expires_at(std::chrono::steady_clock::time_point::max());
        boost::system::error_code error; /// NOLINT(misc-include-cleaner) Declared by the public boost/system/error_code.hpp provider.
        co_await state->changed.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, error));
        if (cancelled || (co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
        {
            state->fail(AsyncError::cancelled());
        }
    }
    if (state->failure)
    {
        co_return std::unexpected(std::move(*state->failure));
    }
    co_return graph->createInputValues(readInputField, std::move(state->results));
}

boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> AsyncGraphExecution::run()
{
    PRECONDITION(executor.running_in_this_thread(), "Run async graph execution on its strand");
    PRECONDITION(!std::exchange(runStarted, true), "A row's async graph execution can only be run once");
    PRECONDITION(
        !(co_await boost::asio::this_coro::throw_if_cancelled()),
        "AsyncGraphExecution::run requires automatic cancellation exceptions to be disabled at the co_spawn entry");
    if (cancelled || (co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
    {
        co_return std::unexpected(AsyncError::cancelled());
    }

    cells.reserve(graph->getCalls().size());
    for (const auto& node : graph->getCalls())
    {
        cells.try_emplace(
            node,
            executor,
            [this, node]
            {
                /// NOLINTNEXTLINE(performance-unnecessary-value-param) coroutine frame must own call across suspension points
                return [](AsyncGraphExecution* self, AsyncCall::Ptr call) -> boost::asio::awaitable<AsyncResult<SharedRuntimeValues>>
                {
                    auto inputs = co_await self->awaitInputValues(call->getDependencies());
                    if (!inputs)
                    {
                        co_return std::unexpected(std::move(inputs.error()));
                    }
                    auto result = co_await self->invoke(call, std::move(*inputs));
                    if (!result)
                    {
                        co_return std::unexpected(std::move(result.error()));
                    }
                    INVARIANT(
                        result->size() == call->getResultTypes().size(),
                        "async function {} produced {} values, but declares {}",
                        call->getFunctionType(),
                        result->size(),
                        call->getResultTypes().size());
                    /// NOLINTBEGIN(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access,readability-simplify-boolean-expr) checked bounds; explicit type/nullability contract
                    IF_INVARIANT(for (size_t index = 0; index < result->size(); ++index) {
                        const auto value = (*result)[index];
                        const auto expected = call->getResultTypes()[index];
                        INVARIANT(
                            value.getDataType() == expected && (!value.isNull() || expected.nullable),
                            "async function {} output {} has type {} (null: {}), expected {}",
                            call->getFunctionType(),
                            index,
                            value.getDataType(),
                            value.isNull(),
                            expected);
                    })
                    /// NOLINTEND(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access,readability-simplify-boolean-expr)
                    co_return std::move(*result);
                }(this, node);
            });
    }

    std::vector<AsyncCall::Ptr> roots;
    roots.reserve(graph->getOutputs().size() + graph->getRequiredCalls().size());
    for (const auto& output : graph->getOutputs())
    {
        if (const auto producer = output.value.getProducer(); producer && !std::ranges::contains(roots, producer))
        {
            roots.push_back(producer);
        }
    }
    for (const auto& producer : graph->getRequiredCalls())
    {
        if (!std::ranges::contains(roots, producer))
        {
            roots.push_back(producer);
        }
    }

    auto inputs = co_await awaitInputValues(roots);
    if (!inputs)
    {
        cancel();
        for (auto& cell : cells | std::views::values)
        {
            co_await cell.join();
        }
        co_return std::unexpected(std::move(inputs.error()));
    }

    std::vector<RuntimeValue> values;
    values.reserve(graph->getOutputs().size());
    for (const auto& output : graph->getOutputs())
    {
        values.push_back(output.value(*inputs));
    }
    IF_INVARIANT(for (const auto& [node, cell] : cells) {
        INVARIANT(cell.finished(), "Successful async graph execution left function {} unfinished", node->getFunctionType());
    })
    co_return SharedRuntimeValues{std::move(values)};
}
}
