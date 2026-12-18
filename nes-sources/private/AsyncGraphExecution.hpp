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
#include <memory>
#include <span>
#include <unordered_map>
#include <DataTypes/RuntimeValue.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <boost/asio/awaitable.hpp>
#include <SharedAsyncResult.hpp>

namespace NES
{

/// One row's lazy execution of an immutable graph. Node identity, not structural equality, keys memoization.
/// All methods run on the executor strand. The caller must keep this execution alive until `run()` completes.
class AsyncGraphExecution final
{
public:
    using Invoke = std::function<boost::asio::awaitable<AsyncResult<SharedRuntimeValues>>(AsyncCall::Ptr, AsyncInputValues)>;
    using ReadInputField = std::function<RuntimeValue(const InputFieldReference&)>;
    AsyncGraphExecution(
        SharedAsyncResult::Strand executor, std::shared_ptr<const AsyncCallGraph> graph, ReadInputField readInputField, Invoke invoke);
    AsyncGraphExecution(const AsyncGraphExecution&) = delete;
    AsyncGraphExecution& operator=(const AsyncGraphExecution&) = delete;
    AsyncGraphExecution(AsyncGraphExecution&&) = delete;
    AsyncGraphExecution& operator=(AsyncGraphExecution&&) = delete;
    ~AsyncGraphExecution() = default;
    [[nodiscard]] boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> run();
    void cancel();

private:
    [[nodiscard]] boost::asio::awaitable<AsyncResult<AsyncInputValues>> awaitInputValues(std::span<const AsyncCall::Ptr> producers);
    SharedAsyncResult::Strand executor;
    std::shared_ptr<const AsyncCallGraph> graph;
    ReadInputField readInputField;
    Invoke invoke;
    std::unordered_map<AsyncCall::Ptr, SharedAsyncResult> cells;
    bool cancelled = false;
    [[maybe_unused]] bool runStarted = false;
};

}
