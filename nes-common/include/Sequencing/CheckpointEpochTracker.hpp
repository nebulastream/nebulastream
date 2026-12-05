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
#include <cstdint>
#include <map>
#include <optional>
#include <ranges>
#include <set>
#include <tuple>
#include <folly/Synchronized.h>

namespace NES::Sequencing
{

class CheckpointEpochTracker
{
    struct Progress
    {
        std::optional<uint64_t> epoch;
        uint64_t next = 0;
        std::optional<uint64_t> last;
        std::set<uint64_t> pending;

        [[nodiscard]] bool complete() const { return last && next > *last; }
    };

    using Map = std::map<uint64_t, Progress>;

public:
    /// Takes a checkpoint stamp (epoch origin id, epoch, epoch ts, last in epoch). Returns std::nullopt if the stamp belongs to a different
    /// epoch than the one currently tracked for its origin, otherwise whether the epochs of all origins are complete.
    std::optional<bool> emplace(const std::tuple<uint64_t, uint64_t, uint64_t, bool>& stamp)
    {
        const auto& [origin, epoch, ts, isLast] = stamp;
        auto wlocked = origins.wlock();
        auto& progress = (*wlocked)[origin];
        if (!progress.epoch)
        {
            progress.epoch = epoch;
        }
        if (*progress.epoch != epoch)
        {
            return std::nullopt;
        }
        if (isLast)
        {
            progress.last = ts;
        }
        if (ts >= progress.next)
        {
            progress.pending.insert(ts);
        }
        while (!progress.pending.empty() && *progress.pending.begin() == progress.next)
        {
            progress.pending.erase(progress.pending.begin());
            ++progress.next;
        }
        return allComplete(*wlocked);
    }

    [[nodiscard]] bool isComplete() const { return allComplete(*origins.rlock()); }

    /// Clears the epochs of all known origins, so that each origin can begin a new epoch of arbitrary value.
    void reset()
    {
        for (auto& progress : *origins.wlock() | std::views::values)
        {
            progress = Progress{};
        }
    }

private:
    static bool allComplete(const Map& map)
    {
        return !map.empty() && std::ranges::all_of(map | std::views::values, &Progress::complete);
    }

    folly::Synchronized<Map> origins;
};

}
