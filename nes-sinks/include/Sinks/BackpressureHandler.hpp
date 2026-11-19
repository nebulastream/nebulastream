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

#include <cstddef>
#include <cstdint>
#include <deque>
#include <optional>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <folly/Synchronized.h>
#include <BackpressureChannel.hpp>

namespace NES
{

/// Buffers tuple buffers that downstream is not yet ready to accept and applies backpressure with hysteresis.
///
/// A sink calls `onFull` when its outbound channel rejects a buffer (queue full / max in-flight reached).
/// The handler stashes the buffer in an internal deque and acquires backpressure from the
/// associated `BackpressureController` once the deque hits `upperThreshold`.
///
/// Exactly one buffer is kept "pending" at any time so the sink has something to retry on its next
/// call, breaking the deadlock that would arise if both deque and pending slot were empty while
/// upstream is blocked on backpressure.
///
/// `onSuccess` is called when a buffer was accepted by the channel. The handler clears the pending
/// slot, releases backpressure once the deque drops to `lowerThreshold`, and returns the next
/// queued buffer (if any) so the sink can immediately attempt the next send.
///
/// Note: `onFull`/`onSuccess` let a newly arriving buffer overtake buffers that are already queued.
/// Sinks that require in-order delivery should use `send` instead, which never lets that happen.
class BackpressureHandler
{
    struct State
    {
        bool hasBackpressure = false;
        std::deque<TupleBuffer> buffered;
        SequenceNumber pendingSequenceNumber = INVALID<SequenceNumber>;
        ChunkNumber pendingChunkNumber = INVALID<ChunkNumber>;
        /// Used by `send`: identifies the buffer handed out for the single outstanding retry task, if any.
        const void* retryToken = nullptr;
    };

    folly::Synchronized<State> stateLock;
    size_t upperThreshold;
    size_t lowerThreshold;

    /// Copies of a TupleBuffer share the same memory, which cannot be reused while any copy is alive.
    static const void* identity(const TupleBuffer& buffer) { return buffer.getAvailableMemoryArea<const uint8_t>().data(); }

    /// Acquires/releases backpressure based on the number of queued buffers (hysteresis).
    void updateBackpressure(State& state, BackpressureController& backpressureController) const;

public:
    /// @param upperThreshold Number of buffered tuple buffers at which backpressure is acquired.
    /// @param lowerThreshold Number of buffered tuple buffers at which backpressure is released.
    explicit BackpressureHandler(size_t upperThreshold = 1, size_t lowerThreshold = 0); /// NOLINT(fuchsia-default-arguments-declarations)

    std::optional<TupleBuffer> onFull(TupleBuffer buffer, BackpressureController& backpressureController);
    std::optional<TupleBuffer> onSuccess(BackpressureController& backpressureController);

    /// Order-preserving send. `buffer` is either a new buffer from upstream or the retry buffer previously returned by this function.
    ///
    /// 1. All queued buffers are resent in FIFO order until one is rejected.
    /// 2. Only if the queue was fully drained, `buffer` (if new) is sent. If that is rejected, or the queue could not be
    ///    drained, the new buffer is appended to the end of the queue.
    ///
    /// `trySend(TupleBuffer&) -> bool` returns true iff the buffer was accepted. It is invoked while holding the handler's
    /// lock, so concurrent callers are serialized and cannot overtake each other's queued buffers.
    ///
    /// @return A buffer that the caller must schedule for a retry (e.g. via `repeatTask`) while buffers remain queued.
    ///         At most one retry is outstanding at any time; it is what keeps the queue draining while upstream is blocked.
    template <typename TrySend>
    std::optional<TupleBuffer> send(const TupleBuffer& buffer, BackpressureController& backpressureController, TrySend&& trySend)
    {
        const auto state = stateLock.wlock();

        /// The outstanding retry task only triggers a drain. Its buffer is (or was) the front of the queue and must not be enqueued again.
        const bool isRetry = state->retryToken != nullptr && state->retryToken == identity(buffer);
        if (isRetry)
        {
            state->retryToken = nullptr;
        }

        bool blocked = false;
        while (!state->buffered.empty())
        {
            if (!trySend(state->buffered.front()))
            {
                blocked = true;
                break;
            }
            state->buffered.pop_front();
        }

        if (!isRetry)
        {
            auto newBuffer = buffer;
            if (blocked || !trySend(newBuffer))
            {
                state->buffered.emplace_back(std::move(newBuffer));
            }
        }

        updateBackpressure(*state, backpressureController);

        if (!state->buffered.empty() && state->retryToken == nullptr)
        {
            state->retryToken = identity(state->buffered.front());
            return state->buffered.front();
        }
        return {};
    }

    [[nodiscard]] bool empty() const;
};

}
