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

#include <functional>
#include <optional>
#include <vector>
#include <Sources/AsyncError.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>

namespace NES
{

/// One lazy invocation, many asynchronous subscribers, one immutable result/error. This is not a shared awaitable frame.
/// All methods run on the supplied strand. Each wait has its own timer/cancellation slot; ending a wait never cancels the producer.
/// The owner explicitly cancels the producer and joins it before releasing resources.
class SharedAsyncResult final
{
public:
    using Strand = boost::asio::strand<boost::asio::io_context::executor_type>;
    using Factory = std::function<boost::asio::awaitable<AsyncResult<SharedRuntimeValues>>()>;

    SharedAsyncResult(Strand executor, Factory factory);
    SharedAsyncResult(const SharedAsyncResult&) = delete;
    SharedAsyncResult& operator=(const SharedAsyncResult&) = delete;
    SharedAsyncResult(SharedAsyncResult&&) = delete;
    SharedAsyncResult& operator=(SharedAsyncResult&&) = delete;
    ~SharedAsyncResult() = default;

    [[nodiscard]] boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> get();
    /// Join started work without starting a lazy producer, ignoring its outcome.
    [[nodiscard]] boost::asio::awaitable<void> join();
    void cancel();
    [[nodiscard]] bool finished() const;

private:
    Strand executor;
    Factory factory;
    boost::asio::cancellation_signal producerCancellation;
    bool started = false;
    std::optional<AsyncResult<SharedRuntimeValues>> outcome;
    std::vector<boost::asio::steady_timer*> waiters;
};

}
