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
#include <SharedAsyncResult.hpp>

#include <chrono>
#include <exception>
#include <expected>
#include <optional>
#include <utility>
#include <vector>
#include <Sources/AsyncError.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio co_spawn provider; diagnostic misses direct use below
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; diagnostic misses direct use below
#include <folly/ScopeGuard.h>
#include <ErrorHandling.hpp>

namespace NES
{
SharedAsyncResult::SharedAsyncResult(Strand executor, Factory factory) : executor(std::move(executor)), factory(std::move(factory))
{
}

boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> SharedAsyncResult::get()
{
    PRECONDITION(executor.running_in_this_thread(), "Shared result waits must run on its strand");
#ifndef __clang_analyzer__
    if ((co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
    {
        co_return std::unexpected(AsyncError::cancelled());
    }
#endif
    if (outcome)
    {
        co_return *outcome;
    }
    if (!started)
    {
        started = true;
        /// NOLINTNEXTLINE(misc-include-cleaner) Public <boost/asio/co_spawn.hpp> declares this; provider attribution is incorrect.
        boost::asio::co_spawn(
            executor,
            [](Factory producerFactory) -> boost::asio::awaitable<AsyncResult<SharedRuntimeValues>>
            {
#ifndef __clang_analyzer__
                co_await boost::asio::this_coro::throw_if_cancelled(false);
#endif
                co_return co_await producerFactory();
            }(std::exchange(factory, {})),
            boost::asio::bind_cancellation_slot(
                producerCancellation.slot(),
                [this]([[maybe_unused]] const std::exception_ptr& error, AsyncResult<SharedRuntimeValues> value)
                {
                    INVARIANT(!error, "Async producer coroutine threw an unhandled exception instead of returning AsyncError");
                    outcome = std::move(value);
                    for (auto* const waiter : waiters)
                    {
                        waiter->cancel();
                    }
                    waiters.clear();
                }));
    }
    boost::asio::steady_timer waiter(executor, std::chrono::steady_clock::time_point::max());
    waiters.push_back(&waiter);
    const auto unregister = folly::makeGuard([this, &waiter] { std::erase(waiters, &waiter); });
    /// NOLINTNEXTLINE(misc-include-cleaner) Public <boost/system/error_code.hpp> declares this; provider attribution is incorrect.
    boost::system::error_code error;
    co_await waiter.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, error));
#ifndef __clang_analyzer__
    if ((co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
    {
        co_return std::unexpected(AsyncError::cancelled());
    }
#endif
    INVARIANT(outcome.has_value(), "Unbounded shared result wait woke without completion or cancellation");
    co_return *outcome;
}

boost::asio::awaitable<void> SharedAsyncResult::join()
{
    PRECONDITION(executor.running_in_this_thread(), "Join shared results on their strand");
    if (!started || outcome)
    {
        co_return;
    }
    boost::asio::steady_timer waiter(executor, std::chrono::steady_clock::time_point::max());
    waiters.push_back(&waiter);
    const auto unregister = folly::makeGuard([this, &waiter] { std::erase(waiters, &waiter); });
    /// NOLINTNEXTLINE(misc-include-cleaner) Public <boost/system/error_code.hpp> declares this; provider attribution is incorrect.
    boost::system::error_code error;
    co_await waiter.async_wait(
        boost::asio::bind_cancellation_slot(
            boost::asio::cancellation_slot{}, boost::asio::redirect_error(boost::asio::use_awaitable, error)));
    INVARIANT(outcome.has_value(), "Shared result join woke before producer completed");
}

bool SharedAsyncResult::finished() const
{
    PRECONDITION(executor.running_in_this_thread(), "Inspect shared results on their strand");
    return outcome.has_value();
}

void SharedAsyncResult::cancel()
{
    PRECONDITION(executor.running_in_this_thread(), "Cancel shared results on their strand");
    if (outcome)
    {
        return;
    }
    if (!started)
    {
        outcome = std::unexpected(AsyncError::cancelled());
        factory = {};
        return;
    }
    producerCancellation.emit(boost::asio::cancellation_type::terminal);
}
}
