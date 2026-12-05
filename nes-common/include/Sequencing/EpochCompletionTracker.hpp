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
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <map>
#include <memory>
#include <optional>
#include <ranges>
#include <unordered_map>
#include <unordered_set>
#include <folly/Synchronized.h>

namespace NES::Sequencing
{

/// Detects completed checkpoint epochs.
/// Every checkpoint origin id emits the timestamps 0, 1, 2, ... within an epoch, and tags the last one of the epoch.
/// An epoch is complete for an origin id once all timestamps up to the tagged one have been inserted without gaps.
///
/// Inspired by the NonBlockingMonotonicSeqQueue: every origin id keeps a tree of gapless timestamp ranges which are merged with their
/// neighbors on insertion. Ranges that connect to the low watermark (LWM, all timestamps below it were seen) are garbage collected by
/// advancing the LWM, so only the ranges above the first gap are stored.
///
/// The tracker is thread safe. Origin ids are looked up under a shared lock, the progress of each origin id is guarded by its own lock.
class EpochCompletionTracker
{
public:
    /// Records that the timestamp of the given origin id was seen. Duplicate timestamps and timestamps of removed origin ids are ignored.
    void insert(uint64_t originId, uint64_t timestamp, bool lastInEpoch)
    {
        {
            const auto rlocked = origins.rlock();
            if (const auto it = rlocked->find(originId); it != rlocked->end())
            {
                it->second->wlock()->insert(timestamp, lastInEpoch);
                return;
            }
        }
        auto wlocked = origins.wlock();
        if (removedOrigins.contains(originId))
        {
            return;
        }
        auto& progress = (*wlocked)[originId];
        if (!progress)
        {
            progress = std::make_unique<folly::Synchronized<Progress>>();
        }
        progress->wlock()->insert(timestamp, lastInEpoch);
    }

    /// True if all timestamps of the origin id up to the one tagged as last in the epoch were inserted.
    [[nodiscard]] bool isComplete(uint64_t originId) const
    {
        const auto rlocked = origins.rlock();
        const auto it = rlocked->find(originId);
        return it != rlocked->end() && it->second->rlock()->isComplete();
    }

    /// True if the epoch is complete for every origin id known to the tracker (and at least one origin id is known).
    /// Completion of an origin id is stable until reset, so checking the origin ids one after another is sufficient.
    [[nodiscard]] bool allComplete() const
    {
        const auto rlocked = origins.rlock();
        return !rlocked->empty()
            && std::ranges::all_of(*rlocked | std::views::values, [](const auto& progress) { return progress->rlock()->isComplete(); });
    }

    /// True if exactly the expected number of origin ids is known and the epoch is complete for all of them.
    [[nodiscard]] bool allComplete(const size_t expectedOrigins) const
    {
        const auto rlocked = origins.rlock();
        return rlocked->size() == expectedOrigins
            && std::ranges::all_of(*rlocked | std::views::values, [](const auto& progress) { return progress->rlock()->isComplete(); });
    }

    /// Forgets the origin id, and ignores all of its future timestamps (e.g. buffers of a stopped origin that were still in flight).
    void remove(const uint64_t originId)
    {
        auto wlocked = origins.wlock();
        wlocked->erase(originId);
        removedOrigins.insert(originId);
    }

    /// Resets the progress of all origin ids to the start of a new epoch. Known origin ids stay known, so a new epoch is only
    /// complete once every origin id seen so far completed it.
    void reset()
    {
        for (const auto& progress : *origins.wlock() | std::views::values)
        {
            *progress->wlock() = Progress{};
        }
    }

private:
    struct Progress
    {
        /// All timestamps below the low watermark were seen.
        uint64_t lowWatermark = 0;
        /// Gapless ranges of seen timestamps above the low watermark, as [start, end). Ranges are disjoint, not adjacent to each other,
        /// and start above the low watermark (a range starting at the low watermark is folded into it).
        std::map<uint64_t, uint64_t> ranges;
        std::optional<uint64_t> lastTimestamp;

        void insert(const uint64_t timestamp, const bool lastInEpoch)
        {
            if (lastInEpoch)
            {
                lastTimestamp = timestamp;
            }
            if (timestamp < lowWatermark)
            {
                return;
            }

            auto start = timestamp;
            auto end = timestamp + 1;

            /// Merge with the range ending right before the timestamp (or ignore the timestamp if a range already contains it).
            const auto next = ranges.upper_bound(timestamp);
            if (next != ranges.begin())
            {
                const auto prev = std::prev(next);
                if (prev->second > timestamp)
                {
                    return;
                }
                if (prev->second == timestamp)
                {
                    start = prev->first;
                    ranges.erase(prev);
                }
            }

            /// Merge with the range starting right after the timestamp.
            if (next != ranges.end() && next->first == end)
            {
                end = next->second;
                ranges.erase(next);
            }

            /// Garbage collect: a range starting at the low watermark is compacted into the low watermark.
            if (start == lowWatermark)
            {
                lowWatermark = end;
            }
            else
            {
                ranges.emplace(start, end);
            }
        }

        [[nodiscard]] bool isComplete() const { return lastTimestamp.has_value() && lowWatermark > *lastTimestamp; }
    };

    folly::Synchronized<std::unordered_map<uint64_t, std::unique_ptr<folly::Synchronized<Progress>>>> origins;
    /// Guarded by the write lock of origins.
    std::unordered_set<uint64_t> removedOrigins;
};

}
