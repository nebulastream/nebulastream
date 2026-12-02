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

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>
#include <Runtime/TupleBuffer.hpp>

namespace NES
{

/// Hands the buffers of an `Inference` sink to the `Inference` source of the same model operator, in the same process. The buffers
/// are not copied: the queue holds references to them. The sink pushes on the worker threads; the inference threads of the source pop.
class InferenceChannel
{
public:
    enum class PushResult : uint8_t
    {
        PUSHED,
        /// The channel is full, or no source has opened yet. The caller retries later.
        FULL,
        /// The source has stopped and will never take a buffer again.
        CONSUMER_GONE,
    };

    enum class Role : uint8_t
    {
        SINK,
        SOURCE,
    };

    /// Each half holds one lease from its construction to its destruction, which also runs on a hard stop. They are created in
    /// either order. The source's lease removes the channel when it ends. The sink's does so only if no source ever came and the
    /// sink was not closed; a closed channel stays so that a source that comes later ends its stream.
    class Lease
    {
    public:
        Lease(std::string id, Role role);
        ~Lease();
        Lease(const Lease&) = delete;
        Lease& operator=(const Lease&) = delete;
        Lease(Lease&&) = delete;
        Lease& operator=(Lease&&) = delete;

        InferenceChannel* operator->() const { return channel.get(); }

        /// Ends the lease before the destructor does. Further calls do nothing.
        void release();

    private:
        std::string id;
        Role role;
        std::shared_ptr<InferenceChannel> channel;
    };

    [[nodiscard]] PushResult tryPush(const TupleBuffer& buffer);

    struct Popped
    {
        std::optional<TupleBuffer> buffer;
        /// Closed and drained: no buffer will come any more.
        bool ended = false;
        /// Buffers left in the queue after this one was taken.
        size_t queued = 0;
    };

    /// Pushes refused because the channel was full (for the trace of the source).
    [[nodiscard]] uint64_t refusedPushes() const { return refused.load(std::memory_order_relaxed); }

    /// Waits for a buffer, the end of the stream, or a stop request (then neither a buffer nor the end).
    Popped pop(const std::stop_token& stopToken);

    /// pop without waiting: a buffer if one is queued, else the end if the channel is closed and drained, else neither.
    Popped tryPop();

    /// No further buffers will be pushed.
    void close();

    /// Opens the channel for `buffers` queued buffers; until then, it is full. The source calls it once, when it opens.
    void setCapacity(size_t buffers);
    /// Called after each push and on close, outside the lock of the channel: a source without a waiting thread of its own learns of
    /// new buffers. The source sets it when it opens; it must stay callable until the lease ends, even after a new listener is set.
    void setListener(std::function<void()> listener);

    /// Gives a buffer of at least the given size that the model can read directly, or nothing.
    using InputBuffers = std::function<std::optional<TupleBuffer>(size_t)>;
    /// Set by the source when it opens, if its model has such buffers; empty until then.
    void setInputBuffers(InputBuffers newInputBuffers);
    [[nodiscard]] InputBuffers getInputBuffers();

private:
    std::mutex mutex;
    std::condition_variable_any available;
    std::deque<TupleBuffer> queue;
    size_t capacity = 0;
    bool closed = false;
    bool consumerGone = false;
    /// Changed under the lock of the registry, see Lease.
    bool sourceAttached = false;
    std::atomic<uint64_t> refused{0};
    std::function<void()> listener;
    InputBuffers inputBuffers;
};

}
