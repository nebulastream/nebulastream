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

/// Measures the cost of `NonBlockingMonotonicSeqQueue::emplace` for buffers that cover ranges of sequence numbers.
/// Every configuration inserts the same sequence numbers, so width 1 is the cost without coalescing.
/// Prints one CSV line per configuration and repetition.
/// The time per sequence number comes from a run without per-call clocks, the call latencies from a second run with them.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <thread>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sequencing/NonBlockingMonotonicSeqQueue.hpp>
#include <Sequencing/SequenceData.hpp>

namespace
{
using Clock = std::chrono::steady_clock;

struct Result
{
    double nanosPerSequence;
    double maxCallMicros;
    double p99CallMicros;
};

/// Inserts `numberOfSequences` sequence numbers as ranges of `width` from `threads` threads, which take ranges in order.
/// Returns the elapsed nanoseconds and, if `timeCalls`, fills `all` with the duration of every call.
double insert(const uint64_t numberOfSequences, const uint64_t width, const unsigned threads, const bool timeCalls, std::vector<double>& all)
{
    NES::Sequencing::NonBlockingMonotonicSeqQueue<uint64_t> queue;
    const uint64_t numberOfRanges = numberOfSequences / width;
    std::atomic<uint64_t> nextRange{0};
    std::vector<std::vector<double>> callMicros(threads);

    const auto start = Clock::now();
    std::vector<std::jthread> workers;
    for (unsigned t = 0; t < threads; ++t)
    {
        workers.emplace_back(
            [&, t]
            {
                auto& calls = callMicros[t];
                for (auto range = nextRange.fetch_add(1); range < numberOfRanges; range = nextRange.fetch_add(1))
                {
                    const auto last = (range + 1) * width;
                    const NES::SequenceData data(
                        NES::SequenceNumber(last), static_cast<uint32_t>(width - 1), NES::ChunkNumber(NES::ChunkNumber::INITIAL), true);
                    if (!timeCalls)
                    {
                        queue.emplace(data, last);
                        continue;
                    }
                    const auto callStart = Clock::now();
                    queue.emplace(data, last);
                    calls.push_back(std::chrono::duration<double, std::micro>(Clock::now() - callStart).count());
                }
            });
    }
    workers.clear();
    const auto elapsed = std::chrono::duration<double, std::nano>(Clock::now() - start).count();

    if (queue.getCurrentValue() != numberOfRanges * width)
    {
        std::cerr << "queue did not reach the last sequence number\n";
        std::exit(1);
    }

    for (auto& calls : callMicros)
    {
        all.insert(all.end(), calls.begin(), calls.end());
    }
    return elapsed;
}

Result run(const uint64_t numberOfSequences, const uint64_t width, const unsigned threads)
{
    std::vector<double> unused;
    const auto elapsed = insert(numberOfSequences, width, threads, false, unused);
    std::vector<double> all;
    insert(numberOfSequences, width, threads, true, all);
    std::ranges::sort(all);
    return {
        .nanosPerSequence = elapsed / static_cast<double>(numberOfSequences / width * width),
        .maxCallMicros = all.back(),
        .p99CallMicros = all[all.size() * 99 / 100]};
}
}

int main(int argc, char** argv)
{
    /// The first argument sets the number of sequence numbers.
    const uint64_t numberOfSequences = argc > 1 ? std::strtoull(argv[1], nullptr, 10) : uint64_t{1} << 23;
    constexpr int repetitions = 5;
    std::cout << "threads,width,repetition,ns_per_sequence,p99_call_us,max_call_us\n";
    for (const unsigned threads : {1U, 4U})
    {
        for (const uint64_t width : {1, 4, 16, 64, 256, 1024, 8192, 65536, 1 << 20})
        {
            if (width > numberOfSequences)
            {
                continue;
            }
            for (int repetition = 0; repetition < repetitions; ++repetition)
            {
                const auto result = run(numberOfSequences, width, threads);
                std::cout << threads << ',' << width << ',' << repetition << ',' << result.nanosPerSequence << ',' << result.p99CallMicros
                          << ',' << result.maxCallMicros << '\n';
            }
        }
    }
    return 0;
}
