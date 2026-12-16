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

/// Almost-in-order stress of the sequence queue, as the watermark processor uses it:
/// each thread draws the next sequence number from a shared counter, does `work` units of (jittered) work,
/// then calls emplace(seq, watermark = seq) and getCurrentValue().
/// Usage: seq-queue-benchmark <new|old> <threads> <work> <seconds> [chunks] [cpus]
/// `cpus` is a comma-separated list: thread t is pinned to its t-th entry. Without it no thread is pinned.

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <memory>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>
#include <pthread.h>
#include <sched.h>
#include <Sequencing/NonBlockingMonotonicSeqQueue.hpp>
#include <Sequencing/OldNonBlockingMonotonicSeqQueue.hpp>
#include <Sequencing/SequenceData.hpp>
#include <Sequencing/VarSeqQueue.hpp>

namespace
{
/// Ceiling: only the shared counter and the work, no queue.
struct NoQueue
{
    std::atomic<uint64_t> count{0};
    bool emplace(NES::SequenceData, uint64_t) { return false; }
    uint64_t getCurrentValue() const { return 0; }
};

struct alignas(64) ThreadStats
{
    uint64_t ops = 0;
    uint64_t maxAhead = 0;
};

inline void spin(uint64_t n, uint64_t& rng)
{
    for (uint64_t i = 0; i < n; ++i)
    {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
    }
    asm volatile("" : : "r"(rng));
}

template <typename Queue>
int run(unsigned threads, uint64_t work, double seconds, uint64_t chunks, const std::vector<unsigned>& cpus)
{
    /// Each shared variable on its own cache line, the queue on the heap, so the benchmark adds no false sharing.
    auto queuePtr = std::make_unique<Queue>();
    auto& queue = *queuePtr;
    alignas(128) std::atomic<uint64_t> nextSeq{0};
    alignas(128) std::atomic<bool> stop{false};
    alignas(128) std::atomic<unsigned> ready{0};
    std::vector<ThreadStats> stats(threads);
    std::vector<std::thread> workers;
    for (unsigned t = 0; t < threads; ++t)
    {
        workers.emplace_back(
            [&, t]
            {
                if (!cpus.empty())
                {
                    cpu_set_t set;
                    CPU_ZERO(&set);
                    CPU_SET(cpus.at(t), &set);
                    pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
                }
                uint64_t rng = 0x9E3779B97F4A7C15ULL * (t + 1);
                auto& s = stats[t];
                ready.fetch_add(1);
                while (ready.load() < threads)
                {
                }
                while (!stop.load(std::memory_order_relaxed))
                {
                    const auto seq = nextSeq.fetch_add(1, std::memory_order_relaxed) + 1;
                    /// jitter: uniform in [0, 2*work], mean `work`
                    spin(work == 0 ? 0 : (rng % (2 * work + 1)), rng);
                    for (uint64_t c = 1; c <= chunks; ++c)
                    {
                        queue.emplace(NES::SequenceData(NES::SequenceNumber(seq), NES::ChunkNumber(c), c == chunks), seq);
                    }
                    const auto current = static_cast<uint64_t>(queue.getCurrentValue());
                    s.maxAhead = std::max(s.maxAhead, seq > current ? seq - current : 0);
                    ++s.ops;
                }
            });
    }
    while (ready.load() < threads)
    {
    }
    const auto start = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(std::chrono::duration<double>(seconds));
    stop.store(true);
    for (auto& w : workers)
    {
        w.join();
    }
    const auto elapsed = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    uint64_t ops = 0;
    uint64_t maxAhead = 0;
    for (const auto& s : stats)
    {
        ops += s.ops;
        maxAhead = std::max(maxAhead, s.maxAhead);
    }
    if constexpr (std::is_same_v<Queue, NoQueue>)
    {
        std::printf("threads=%u work=%lu ops=%lu Mops/s=%.2f (no queue)\n", threads, work, ops, ops / elapsed / 1e6);
        return 0;
    }
    const auto final = static_cast<uint64_t>(queue.getCurrentValue());
    if constexpr (requires { queue.overflowHits; })
    {
        std::printf("overflowHits=%lu ", queue.overflowHits.load());
        std::printf("maxCombineRounds=%lu maxCombineScanned=%lu ", queue.maxCombineRounds.load(), queue.maxCombineScanned.load());
    }
    std::printf(
        "threads=%u work=%lu chunks=%lu ops=%lu Mops/s=%.2f maxAhead=%lu final=%lu %s\n",
        threads,
        work,
        chunks,
        ops,
        ops / elapsed / 1e6,
        maxAhead,
        final,
        final == ops ? "OK" : "MISMATCH");
    return final == ops ? 0 : 1;
}
}

int main(int argc, char** argv)
{
    if (argc < 5)
    {
        std::fprintf(stderr, "usage: %s <new|old> <threads> <work> <seconds> [chunks] [cpus]\n", argv[0]);
        return 2;
    }
    const std::string impl = argv[1];
    const auto threads = static_cast<unsigned>(std::stoul(argv[2]));
    const auto work = std::stoull(argv[3]);
    const auto seconds = std::stod(argv[4]);
    const auto chunks = argc > 5 ? std::stoull(argv[5]) : 1ULL;
    std::vector<unsigned> cpus;
    for (std::string list = argc > 6 ? argv[6] : ""; !list.empty();)
    {
        const auto comma = list.find(',');
        cpus.push_back(static_cast<unsigned>(std::stoul(list.substr(0, comma))));
        list = comma == std::string::npos ? "" : list.substr(comma + 1);
    }
    if (impl == "new")
    {
        return run<NES::Sequencing::NonBlockingMonotonicSeqQueue<uint64_t>>(threads, work, seconds, chunks, cpus);
    }
    using NES::VarSequencing::VarSeqQueue;
    if (impl == "pad")
    {
        return run<VarSeqQueue<uint64_t, true, false>>(threads, work, seconds, chunks, cpus);
    }
    if (impl == "early")
    {
        return run<VarSeqQueue<uint64_t, false, true>>(threads, work, seconds, chunks, cpus);
    }
    if (impl == "padearly")
    {
        return run<VarSeqQueue<uint64_t, true, true>>(threads, work, seconds, chunks, cpus);
    }
    if (impl == "comb")
    {
        return run<VarSeqQueue<uint64_t, true, false, true>>(threads, work, seconds, chunks, cpus);
    }
    if (impl == "none")
    {
        return run<NoQueue>(threads, work, seconds, chunks, cpus);
    }
    return run<NES::OldSequencing::OldNonBlockingMonotonicSeqQueue<uint64_t>>(threads, work, seconds, chunks, cpus);
}
