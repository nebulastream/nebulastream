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

/// Thread fuzzer and oracle for NonBlockingMonotonicSeqQueue. Depends only on the queue, so the unit test and a
/// standalone ThreadSanitizer build use the same code.
///
/// The fuzzer injects yields, spins and short sleeps at the queue's interleave points. Each worker records the
/// ticket (a global counter) at which each emplace started and each read started and ended. The oracle then checks:
/// 1. Safety: a value read at ticket T is at most the maximum value of the longest prefix of sequence numbers whose chunks
///    all started emplace before T, and it is the value of one input of that prefix (or 0).
/// 2. Real-time order: if read A ended before read B started, then B >= A.
/// 3. Liveness at quiescence: when all workers wait at a round barrier (and at the end), the value is the maximum value of
///    the longest prefix of complete sequence numbers. Rounds make every round end a possible "end of stream", where a
///    lost overflow drain would stop the value for good.

#include <algorithm>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sequencing/NonBlockingMonotonicSeqQueue.hpp>
#include <Sequencing/SequenceData.hpp>

namespace NES::Sequencing::Fuzz
{

/// Injects a thread switch at an interleave point with probability `intensity` / 1024.
struct FuzzInterleave : DefaultPlatform
{
    static inline std::atomic<uint32_t> intensity{0};

    static uint64_t& state()
    {
        thread_local uint64_t value = 0x9E3779B97F4A7C15ULL;
        return value;
    }

    static void seed(uint64_t seed) { state() = seed | 1U; }

    static void point()
    {
        auto& x = state();
        x ^= x << 13U;
        x ^= x >> 7U;
        x ^= x << 17U;
        if ((x & 1023U) >= intensity.load(std::memory_order::relaxed))
        {
            return;
        }
        switch ((x >> 10U) & 7U)
        {
            case 0:
            case 1:
            case 2:
            case 3:
                std::this_thread::yield();
                break;
            case 7:
                std::this_thread::sleep_for(std::chrono::microseconds((x >> 13U) & 31U));
                break;
            default:
                for (volatile uint64_t i = 0; i < ((x >> 13U) & 1023U); i = i + 1)
                {
                }
        }
    }
};

struct Config
{
    uint64_t seed = 0;
    uint64_t sequences = 2000;
    uint64_t maxChunks = 1;
    /// Inputs are shuffled inside windows of this many inputs.
    uint64_t disorder = 64;
    /// Number of sequence numbers whose chunks are moved `lateBy` inputs later (drift beyond the ring).
    uint64_t lateSequences = 0;
    uint64_t lateBy = 0;
    bool monotonicValues = true;
    int threads = 4;
    uint32_t intensity = 64;
    /// Workers meet at a barrier after every `roundSize` inputs (0 = one round), where the oracle checks liveness.
    uint64_t roundSize = 0;
};

struct Input
{
    SequenceData data;
    uint64_t value;
};

inline std::vector<Input> makeInputs(const Config& config)
{
    std::mt19937_64 rng(config.seed); /// NOLINT(cert-msc32-c,cert-msc51-cpp) deterministic test input
    std::vector<Input> inputs;
    for (uint64_t seq = SequenceNumber::INITIAL; seq < SequenceNumber::INITIAL + config.sequences; ++seq)
    {
        const auto chunks = 1 + (rng() % config.maxChunks);
        for (uint64_t chunk = 0; chunk < chunks; ++chunk)
        {
            const auto value = config.monotonicValues ? (seq * 16) + chunk : 1 + (rng() % 1'000'000);
            inputs.push_back({SequenceData(SequenceNumber(seq), ChunkNumber(ChunkNumber::INITIAL + chunk), chunk + 1 == chunks), value});
        }
    }
    for (size_t start = 0; start < inputs.size(); start += config.disorder)
    {
        std::shuffle(inputs.begin() + start, inputs.begin() + std::min(start + config.disorder, inputs.size()), rng);
    }
    for (uint64_t i = 0; i < config.lateSequences && !inputs.empty(); ++i)
    {
        const auto from = rng() % inputs.size();
        const auto to = std::min<size_t>(from + config.lateBy, inputs.size() - 1);
        std::rotate(inputs.begin() + from, inputs.begin() + from + 1, inputs.begin() + to + 1);
    }
    return inputs;
}

struct Record
{
    size_t input;
    uint64_t emplaceTicket;
    uint64_t readStart;
    uint64_t readEnd;
    uint64_t value;
    bool advanced;
};

/// Runs one fuzz case on a queue of type Queue (any type with emplace(SequenceData, uint64_t) and getCurrentValue()).
/// Returns an error message, or nothing if the oracle accepts the run.
template <class Queue>
std::optional<std::string> runCaseOn(const Config& config)
{
    const auto inputs = makeInputs(config);
    FuzzInterleave::intensity = config.intensity;
    Queue queue;
    std::atomic<size_t> next{0};
    std::atomic<uint64_t> ticket{0};
    std::vector<std::vector<Record>> logs(config.threads);

    /// Expected value after the first e inputs: maximum of the longest prefix whose chunks are all among them.
    const auto roundSize = config.roundSize == 0 ? inputs.size() : config.roundSize;
    std::vector<uint64_t> chunksTotal(config.sequences + 1, 0);
    for (const auto& input : inputs)
    {
        ++chunksTotal[input.data.sequenceNumber];
    }
    std::vector<uint64_t> chunksSeen(config.sequences + 1, 0);
    std::vector<uint64_t> valueSeen(config.sequences + 1, 0);
    uint64_t readyPrefix = 0;
    uint64_t readyMax = 0;
    std::atomic<size_t> roundEnd{std::min(roundSize, inputs.size())};
    std::atomic<bool> done{false};
    std::optional<std::string> livenessError;
    auto onRoundEnd = [&]() noexcept
    {
        const auto end = roundEnd.load();
        for (size_t i = end - std::min<size_t>(end, roundSize); i < end; ++i)
        {
            const auto seq = inputs[i].data.sequenceNumber;
            ++chunksSeen[seq];
            valueSeen[seq] = std::max(valueSeen[seq], inputs[i].value);
        }
        while (readyPrefix < config.sequences && chunksSeen[readyPrefix + 1] == chunksTotal[readyPrefix + 1])
        {
            ++readyPrefix;
            readyMax = std::max(readyMax, valueSeen[readyPrefix]);
        }
        if (!livenessError && queue.getCurrentValue() != readyMax)
        {
            livenessError = "value " + std::to_string(queue.getCurrentValue()) + " instead of " + std::to_string(readyMax)
                + " after input " + std::to_string(end) + " with all workers waiting (seed " + std::to_string(config.seed) + ")";
        }
        next = end;
        roundEnd = std::min(end + roundSize, inputs.size());
        done = end >= inputs.size();
    };
    std::barrier sync(config.threads, onRoundEnd);
    std::vector<std::thread> workers;
    for (int t = 0; t < config.threads; ++t)
    {
        workers.emplace_back(
            [&, t]
            {
                FuzzInterleave::seed((config.seed * 1000003) + static_cast<uint64_t>(t));
                while (!done.load())
                {
                    const auto end = roundEnd.load();
                    for (size_t i; (i = next.fetch_add(1)) < end;)
                    {
                        Record record{};
                        record.input = i;
                        record.emplaceTicket = ticket.fetch_add(1);
                        record.advanced = queue.emplace(inputs[i].data, inputs[i].value);
                        record.readStart = ticket.fetch_add(1);
                        record.value = queue.getCurrentValue();
                        record.readEnd = ticket.fetch_add(1);
                        logs[t].push_back(record);
                    }
                    sync.arrive_and_wait();
                }
            });
    }
    for (auto& worker : workers)
    {
        worker.join();
    }
    FuzzInterleave::intensity = 0;
    if (livenessError)
    {
        return livenessError;
    }

    /// Per sequence number: the ticket at which its last chunk started, and its largest value.
    const auto sequences = config.sequences;
    std::vector<uint64_t> seqReady(sequences + 1, 0);
    std::vector<uint64_t> seqMax(sequences + 1, 0);
    std::map<uint64_t, uint64_t> firstSeqOfValue;
    for (const auto& log : logs)
    {
        for (const auto& record : log)
        {
            const auto& input = inputs[record.input];
            const auto seq = input.data.sequenceNumber;
            seqReady[seq] = std::max(seqReady[seq], record.emplaceTicket);
            seqMax[seq] = std::max(seqMax[seq], input.value);
            auto [it, inserted] = firstSeqOfValue.try_emplace(input.value, seq);
            if (!inserted)
            {
                it->second = std::min(it->second, seq);
            }
        }
    }
    std::vector<uint64_t> prefixReady(sequences + 1, 0);
    std::vector<uint64_t> prefixMax(sequences + 1, 0);
    for (uint64_t k = 1; k <= sequences; ++k)
    {
        prefixReady[k] = std::max(prefixReady[k - 1], seqReady[k]);
        prefixMax[k] = std::max(prefixMax[k - 1], seqMax[k]);
    }

    const auto describe = [&](const Record& r, const std::string& what)
    {
        return what + " (seed " + std::to_string(config.seed) + ", read value " + std::to_string(r.value) + " at ticket "
            + std::to_string(r.readEnd) + ", after emplace of seq " + std::to_string(inputs[r.input].data.sequenceNumber) + ")";
    };

    /// 1. Safety.
    for (const auto& log : logs)
    {
        for (const auto& record : log)
        {
            /// Largest k whose prefix was ready (all chunks started) before the read ended.
            const auto k = static_cast<uint64_t>(
                std::upper_bound(prefixReady.begin() + 1, prefixReady.end(), record.readEnd) - (prefixReady.begin() + 1));
            if (record.value > prefixMax[k])
            {
                return describe(record, "value above the maximum of the ready prefix 1.." + std::to_string(k));
            }
            if (record.value != 0 && firstSeqOfValue.at(record.value) > k)
            {
                return describe(record, "value of a sequence number outside the ready prefix 1.." + std::to_string(k));
            }
        }
    }

    /// 2. Real-time order: walk the tickets; a read that starts must see at least every read that ended before.
    std::vector<std::pair<uint64_t, const Record*>> events;
    for (const auto& log : logs)
    {
        for (const auto& record : log)
        {
            events.emplace_back(record.readStart, &record);
            events.emplace_back(record.readEnd, &record);
        }
    }
    std::ranges::sort(events, {}, &std::pair<uint64_t, const Record*>::first);
    uint64_t maxEnded = 0;
    for (const auto& [at, record] : events)
    {
        if (at == record->readStart && record->value < maxEnded)
        {
            return describe(*record, "value decreased below " + std::to_string(maxEnded) + ", which an earlier read returned");
        }
        if (at == record->readEnd)
        {
            maxEnded = std::max(maxEnded, record->value);
        }
    }

    /// 3. Final value.
    if (queue.getCurrentValue() != prefixMax[sequences])
    {
        return "final value " + std::to_string(queue.getCurrentValue()) + " instead of " + std::to_string(prefixMax[sequences])
            + " (seed " + std::to_string(config.seed) + ")";
    }
    const auto anyAdvanced
        = std::ranges::any_of(logs, [](const auto& log) { return std::ranges::any_of(log, &Record::advanced); });
    if (prefixMax[sequences] != 0 && !anyAdvanced)
    {
        return "no emplace call reported an advance (seed " + std::to_string(config.seed) + ")";
    }
    return std::nullopt;
}

/// The fuzz cases of one seed: monotonic and random timestamps, chunks, disorder, late sequence numbers, round barriers.
inline std::vector<Config> suiteConfigs(uint64_t seed)
{
    return {
        {.seed = seed, .sequences = 3000, .maxChunks = 1, .disorder = 8, .threads = 2},
        {.seed = seed, .sequences = 2000, .maxChunks = 4, .disorder = 64, .threads = 4},
        {.seed = seed, .sequences = 2000, .maxChunks = 3, .disorder = 512, .threads = 3, .intensity = 200},
        {.seed = seed, .sequences = 2000, .maxChunks = 2, .disorder = 16, .lateSequences = 5, .lateBy = 1500, .threads = 4},
        {.seed = seed, .sequences = 2000, .maxChunks = 4, .disorder = 128, .monotonicValues = false, .threads = 4},
        {.seed = seed, .sequences = 1000, .maxChunks = 1, .disorder = 1000, .monotonicValues = false, .threads = 8, .intensity = 16},
        {.seed = seed, .sequences = 1500, .maxChunks = 1, .disorder = 6, .threads = 2, .intensity = 300, .roundSize = 3},
        {.seed = seed, .sequences = 1000, .maxChunks = 3, .disorder = 12, .monotonicValues = false, .threads = 3, .roundSize = 5},
    };
}

/// Runs the fuzz cases on Queue; `name` prefixes the error message.
template <class Queue>
std::optional<std::string> runSuiteOn(uint64_t seed, const std::string& name)
{
    const auto configs = suiteConfigs(seed);
    for (const auto& config : configs)
    {
        if (auto error = runCaseOn<Queue>(config))
        {
            return name + ": " + *error;
        }
    }
    return std::nullopt;
}

/// The ring queue with interleave points. Small rings force slot reuse and the overflow path.
template <uint64_t Capacity>
std::optional<std::string> runSuite(uint64_t seed)
{
    return runSuiteOn<NonBlockingMonotonicSeqQueue<uint64_t, Capacity, FuzzInterleave>>(seed, "capacity " + std::to_string(Capacity));
}

}
