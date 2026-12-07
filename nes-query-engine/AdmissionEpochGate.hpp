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

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <ranges>
#include <unordered_map>

namespace NES
{

/// Checkpoint alignment at the admission queue of one query (stateful checkpointing only).
/// The producers of the query (its network sources) may only admit buffers of the current admission epoch. A producer that sees a
/// buffer of a later epoch blocks until every network source of the query reached that epoch; then all blocked producers are
/// released at once.
///
/// Assumption: each network source receives the epochs strictly in order. The upstream sink pipeline only processes (and thus emits)
/// buffers of its current epoch (attempt rejects later ones) and the network channel is sequential. So the first buffer of a new
/// epoch tells that the source finished all earlier epochs.
/// Assumption: each network source receives buffers of exactly one checkpoint origin id, so counting the checkpoint origin ids that
/// reached an epoch counts the network sources that reached it.
class AdmissionEpochGate
{
public:
    static constexpr uint64_t INITIAL_ADMISSION_EPOCH = 0;

    /// Called when a network source of the query starts.
    void registerSource()
    {
        const std::scoped_lock lock(mutex);
        ++networkSources;
    }

    /// Called when a network source of the query stopped. Fewer sources have to reach the next epoch, so it may advance now.
    void unregisterSource()
    {
        const std::scoped_lock lock(mutex);
        if (networkSources > 0)
        {
            --networkSources;
        }
        advance();
    }

    /// Returns true if the buffer of `epoch` from `checkpointOriginId` may enter the admission queue. Otherwise, the caller is blocked
    /// for at most `timeout` until the admission epoch reached `epoch`. Returns false if it did not, so that the producer can check
    /// whether it was requested to stop before it retries.
    bool admit(const uint64_t checkpointOriginId, const uint64_t epoch, const std::chrono::milliseconds timeout)
    {
        std::unique_lock lock(mutex);
        auto& latest = latestEpochs.try_emplace(checkpointOriginId, INITIAL_ADMISSION_EPOCH).first->second;
        latest = std::max(latest, epoch);
        advance();
        return condition.wait_for(lock, timeout, [&] { return epoch <= admissionEpoch; });
    }

private:
    /// Must hold the mutex. Advances the admission epoch as long as all network sources reached a later epoch.
    void advance()
    {
        const auto previous = admissionEpoch;
        if (networkSources == 0)
        {
            /// No source left to wait for: release everything.
            for (const auto epoch : latestEpochs | std::views::values)
            {
                admissionEpoch = std::max(admissionEpoch, epoch);
            }
        }
        else
        {
            /// Origins of stopped sources stay counted if they already reached a later epoch, which may advance the epoch early
            /// while the query shuts down.
            while (static_cast<size_t>(std::ranges::count_if(latestEpochs | std::views::values, [&](const auto epoch) { return epoch > admissionEpoch; }))
                   >= networkSources)
            {
                ++admissionEpoch;
            }
        }
        if (admissionEpoch != previous)
        {
            condition.notify_all();
        }
    }

    std::mutex mutex;
    std::condition_variable condition;
    size_t networkSources = 0;
    uint64_t admissionEpoch = INITIAL_ADMISSION_EPOCH;
    /// Highest epoch seen per checkpoint origin id (i.e. per network source).
    std::unordered_map<uint64_t, uint64_t> latestEpochs;
};

}
