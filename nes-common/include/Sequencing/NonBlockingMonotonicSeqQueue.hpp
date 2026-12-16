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
#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <Identifiers/Identifiers.hpp>
#include <Sequencing/SequenceData.hpp>
#include <ErrorHandling.hpp>

namespace NES::Sequencing
{

/// Receives values with a sequence number (split into chunks) and publishes the maximum value of the longest gap-free
/// prefix of completed sequence numbers. The watermark processor uses one queue per origin.
///
/// Example with single-chunk sequences, input [<1,T1>,<2,T2>,<4,T4>,<6,T6>,<3,T3>,<7,T7>,<5,T5>]:
/// getCurrentValue returns, after each emplace, max(T1), max(T1,T2), unchanged, unchanged, max(T1..T4), unchanged, max(T1..T7).
/// NES expects watermarks to grow with the sequence number. Then this is the value of the last sequence number in the prefix.
/// If a bug breaks that rule, a smaller value never lowers the published value: it stays at the largest value seen so far.
///
/// Design (similar to the availability buffer of the LMAX Disruptor multi-producer sequencer):
/// - A ring of `Capacity` slots. The sequence number `s` uses slot `s % Capacity`. A slot holds the chunk counter and the
///   merged value of a sequence number that is not yet complete, and the value and the tag `doneSeq` of a complete one.
///   The tag is the full sequence number, so a slot from an earlier round of the ring never looks complete.
/// - The thread that completes a sequence number writes the value and then the tag (release). It then scans forward from
///   `base` (the end of the gap-free prefix) while the tags match, and moves `base` with one CAS over the whole range.
///   The thread whose CAS succeeds merges the values of that range into `current`.
/// - A slot can be used again for `s + Capacity` only after `base >= s`. Thus no thread waits for a free slot.
///   Sequence numbers at or after `windowEnd` go to an overflow map that a mutex protects. The map is drained into the
///   ring when `base` moves. `windowEnd` changes only while the mutex is held, so all chunks of one sequence number go to
///   the same place (ring or map).
///
/// `Platform` exists for verification tools; production uses DefaultPlatform. `Platform::point()` is called where the order of
/// two threads matters (a thread fuzzer injects thread switches there). The mutex and map types can be replaced for a model
/// checker that cannot call compiled library code. A separate template argument keeps test and production instantiations
/// apart (no ODR violation).
struct DefaultPlatform
{
    static void point() { }

    using Mutex = std::mutex;
    template <class Key, class Value>
    using Map = std::map<Key, Value>;
};

template <std::unsigned_integral T, uint64_t Capacity = 8192, class Platform = DefaultPlatform>
class NonBlockingMonotonicSeqQueue
{
    static_assert(Capacity > 0, "Capacity must be greater than 0");

    struct Slot
    {
        /// Sum of the chunk contributions: -1 for each chunk that is not the last, +lastChunkIndex for the last chunk.
        /// It is 0 exactly when all chunks are seen, so it is 0 again when the slot is used for the next round.
        std::atomic<int64_t> chunkCounter{0};
        /// Merged value of the chunks seen so far. The completing thread resets it to 0.
        std::atomic<T> chunkValue{0};
        /// Value of the completed sequence number. Written before `doneSeq`.
        std::atomic<T> value{0};
        /// Sequence number that completed in this slot most recently.
        std::atomic<SequenceNumber::Underlying> doneSeq{0};
    };

    struct OverflowEntry
    {
        int64_t chunkCounter = 0;
        T value = 0;
        bool complete = false;
    };

public:
    NonBlockingMonotonicSeqQueue() : ring(std::make_unique<std::array<Slot, Capacity>>()) { }

    NonBlockingMonotonicSeqQueue(const NonBlockingMonotonicSeqQueue&) = delete;
    NonBlockingMonotonicSeqQueue& operator=(const NonBlockingMonotonicSeqQueue&) = delete;

    /// Returns true if this call moved the end of the gap-free prefix, so the current value may have changed.
    bool emplace(SequenceData sequenceData, T newValue)
    {
        const auto seq = sequenceData.sequenceNumber;
        PRECONDITION(seq != SequenceNumber::INVALID, "SequenceNumber is invalid");
        PRECONDITION(sequenceData.chunkNumber != ChunkNumber::INVALID, "ChunkNumber is invalid");
        INVARIANT(
            seq > base.load(std::memory_order_relaxed),
            "Invalid sequenceNumber: {} has already been seen. Current Sequence: {}",
            seq,
            base.load(std::memory_order_relaxed));

        if (seq >= windowEnd.load(std::memory_order_acquire))
        {
            Platform::point();
            std::unique_lock lock(overflowMutex);
            auto advanced = drainOverflow();
            if (seq >= windowEnd.load(std::memory_order_relaxed))
            {
                return emplaceInOverflow(sequenceData, newValue) || advanced;
            }
            lock.unlock();
            Platform::point();
            return emplaceInRing(sequenceData, newValue) || advanced;
        }
        return emplaceInRing(sequenceData, newValue);
    }

    /// Returns the current value. It never decreases. A concurrent emplace can make it larger at any time.
    T getCurrentValue() const { return current.load(std::memory_order_acquire); }

private:
    static constexpr int64_t chunkContribution(const SequenceData& sequenceData)
    {
        return sequenceData.lastChunk ? static_cast<int64_t>(sequenceData.chunkNumber - ChunkNumber::INITIAL) : -1;
    }

    Slot& slotOf(SequenceNumber::Underlying seq) { return (*ring)[seq % Capacity]; }

    /// Strong CAS: same instruction as a weak one on x86, and a model checker does not have to explore spurious failures.
    static void storeMax(std::atomic<T>& target, T value)
    {
        auto old = target.load(std::memory_order_relaxed);
        while (old < value && !target.compare_exchange_strong(old, value, std::memory_order_acq_rel, std::memory_order_relaxed))
        {
        }
    }

    bool emplaceInRing(const SequenceData& sequenceData, T newValue)
    {
        auto& slot = slotOf(sequenceData.sequenceNumber);
        if (sequenceData.lastChunk && sequenceData.chunkNumber == ChunkNumber::INITIAL)
        {
            /// Not split into chunks: the counter and the merged value are not used.
            slot.value.store(newValue, std::memory_order_relaxed);
        }
        else
        {
            /// The value must be merged before the counter changes, so that the completing thread sees it.
            storeMax(slot.chunkValue, newValue);
            Platform::point();
            if (slot.chunkCounter.fetch_add(chunkContribution(sequenceData), std::memory_order_acq_rel) + chunkContribution(sequenceData)
                != 0)
            {
                return false;
            }
            Platform::point();
            slot.value.store(slot.chunkValue.exchange(0, std::memory_order_relaxed), std::memory_order_relaxed);
        }
        Platform::point();
        slot.doneSeq.store(sequenceData.sequenceNumber, std::memory_order_release);
        return advance();
    }

    /// Like advanceWithoutDrain(), then drains the overflow map if this call moved `base`.
    bool advance()
    {
        auto advanced = advanceWithoutDrain();
        Platform::point();
        /// Must come after the CAS on `base` (seq_cst on both sides): either this load sees the entry that another thread
        /// adds to the map, or that thread sees the new `base` when it drains (see emplaceInOverflow).
        if (advanced && overflowSize.load(std::memory_order_seq_cst) != 0)
        {
            const std::scoped_lock lock(overflowMutex);
            drainOverflow();
        }
        return advanced;
    }

    /// Requires overflowMutex. Moves all entries before the new window end into the ring and publishes the window end.
    bool drainOverflow()
    {
        auto advanced = false;
        while (true)
        {
            const auto newWindowEnd = base.load(std::memory_order_seq_cst) + Capacity + 1;
            Platform::point();
            auto movedCompleted = false;
            for (auto it = overflow.begin(); it != overflow.end() && it->first < newWindowEnd; it = overflow.erase(it))
            {
                auto& slot = slotOf(it->first);
                if (it->second.complete)
                {
                    slot.value.store(it->second.value, std::memory_order_relaxed);
                    slot.doneSeq.store(it->first, std::memory_order_release);
                    movedCompleted = true;
                }
                else
                {
                    /// Other chunks of this sequence number use the slot only after they see the new window end (release below).
                    slot.chunkCounter.store(it->second.chunkCounter, std::memory_order_relaxed);
                    slot.chunkValue.store(it->second.value, std::memory_order_relaxed);
                }
                overflowSize.fetch_sub(1, std::memory_order_relaxed);
                Platform::point();
            }
            windowEnd.store(newWindowEnd, std::memory_order_release);
            if (!movedCompleted || !advanceWithoutDrain())
            {
                return advanced;
            }
            advanced = true;
        }
    }

    /// Moves `base` over all completed sequence numbers that follow it. Returns true if this call moved `base`.
    /// Does not take overflowMutex, so drainOverflow() can call it.
    bool advanceWithoutDrain()
    {
        auto advanced = false;
        /// Every caller stored a `doneSeq` before. Without this fence, two threads that complete neighbouring sequence numbers
        /// can each miss the other's store (store buffering), and the prefix stops before both until the next completion.
        /// At the end of a stream that would stop the watermark for good. Found by GenMC (SeqQueueGenMC.cpp, scenario 1).
        std::atomic_thread_fence(std::memory_order_seq_cst);
        auto oldBase = base.load(std::memory_order_acquire);
        while (true)
        {
            auto newBase = oldBase;
            T maxValue = 0;
            while (slotOf(newBase + 1).doneSeq.load(std::memory_order_acquire) == newBase + 1)
            {
                /// If another thread moves `base` past this slot and the slot is used again, the value can be from the next round.
                /// In that case the CAS below fails and the value is not used.
                maxValue = std::max(maxValue, slotOf(newBase + 1).value.load(std::memory_order_relaxed));
                ++newBase;
                Platform::point();
            }
            if (newBase == oldBase)
            {
                return advanced;
            }
            Platform::point();
            if (base.compare_exchange_strong(oldBase, newBase, std::memory_order_seq_cst))
            {
                Platform::point();
                storeMax(current, maxValue);
                advanced = true;
                oldBase = newBase;
            }
        }
    }

    /// Requires overflowMutex.
    bool emplaceInOverflow(const SequenceData& sequenceData, T newValue)
    {
        auto [it, inserted] = overflow.try_emplace(sequenceData.sequenceNumber);
        if (inserted)
        {
            /// Must come before the drain below reads `base` (seq_cst on both sides, see advance()).
            overflowSize.fetch_add(1, std::memory_order_seq_cst);
            Platform::point();
        }
        auto& entry = it->second;
        INVARIANT(!entry.complete, "Sequence number {} has already been completed", sequenceData.sequenceNumber);
        entry.value = std::max(entry.value, newValue);
        entry.chunkCounter += chunkContribution(sequenceData);
        entry.complete = entry.chunkCounter == 0;
        /// `base` can have moved since the last drain, and a thread that moved it could have missed this entry.
        return drainOverflow();
    }

    std::unique_ptr<std::array<Slot, Capacity>> ring;
    /// End of the gap-free prefix of completed sequence numbers. 0 is before the first sequence number.
    alignas(64) std::atomic<SequenceNumber::Underlying> base{0};
    /// Maximum value of the gap-free prefix.
    alignas(64) std::atomic<T> current{0};
    /// Sequence numbers before this go to the ring. Changes only while overflowMutex is held.
    alignas(64) std::atomic<SequenceNumber::Underlying> windowEnd{Capacity + 1};
    std::atomic<size_t> overflowSize{0};
    typename Platform::Mutex overflowMutex;
    typename Platform::template Map<SequenceNumber::Underlying, OverflowEntry> overflow;
};

}
