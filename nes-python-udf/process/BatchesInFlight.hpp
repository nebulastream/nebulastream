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

#include <chrono>
#include <cstddef>

namespace NES
{

/// How many batches a UDF process may hold at a time. Batches that it gets in advance keep it from running dry between short batches. With
/// long ones they only wait behind the current batch while other processes are idle, for example if a row is a window of video frames that
/// the UDF works on for seconds. So a process gets more than one batch only after it answered one quickly, and only while its current batch
/// may still be a quick one: one empty window between long ones must not let the next ones queue behind each other.
class BatchesInFlight
{
public:
    using Clock = std::chrono::steady_clock;

    /// From here on, the gap until the next batch arrives (well below a millisecond) is small against the batch.
    static constexpr auto LONG_BATCH = std::chrono::milliseconds(10);

    explicit BatchesInFlight(const size_t max) : max(max) { }

    [[nodiscard]] size_t limit(const Clock::time_point now) const { return quick && now - started < LONG_BATCH ? max : 1; }

    /// The process got a batch; `first` if it had none before, so that it starts with this one now.
    void sent(const bool first, const Clock::time_point now)
    {
        if (first)
        {
            started = now;
        }
    }

    /// The process answered the oldest batch, and starts with the next one if it has one.
    void answered(const Clock::time_point now)
    {
        quick = now - started < LONG_BATCH;
        started = now;
    }

private:
    size_t max;
    bool quick = false;
    Clock::time_point started;
};

}
