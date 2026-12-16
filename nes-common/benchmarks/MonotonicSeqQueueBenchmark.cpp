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

/// Compares the throughput of the old (linked blocks + ChunkCollector) and the new (ring) monotonic sequence queue.
/// Each worker takes the next input position from a shared counter, calls emplace and then getCurrentValue.
/// Arguments: [sequences] [runs] [thread counts, e.g. "1,2,4"] [CPU list, e.g. "0,8,2"]. With a CPU list, worker t runs
/// on the t-th CPU of the list and the main thread on the first; without it no thread is pinned. Output: CSV lines "impl,workload,threads,run,mops".

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <pthread.h>
#include <sched.h>
#include <type_traits>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sequencing/NonBlockingMonotonicSeqQueue.hpp>
#include <Sequencing/SequenceData.hpp>
#include <LegacyNonBlockingMonotonicSeqQueue.hpp>

namespace
{
using NES::ChunkNumber;
using NES::SequenceData;
using NES::SequenceNumber;

struct Input
{
    SequenceData data;
    uint64_t value;
};

/// `chunks` chunks per sequence number; positions are shuffled inside windows of `disorder` inputs (1 = in order).
std::vector<Input> makeInputs(uint64_t sequences, uint64_t chunks, uint64_t disorder)
{
    std::vector<Input> inputs;
    inputs.reserve(sequences * chunks);
    for (uint64_t seq = SequenceNumber::INITIAL; seq < SequenceNumber::INITIAL + sequences; ++seq)
    {
        for (uint64_t chunk = 0; chunk < chunks; ++chunk)
        {
            const bool last = chunk + 1 == chunks;
            inputs.push_back({SequenceData(SequenceNumber(seq), ChunkNumber(ChunkNumber::INITIAL + chunk), last), seq * 10 + chunk});
        }
    }
    std::mt19937_64 rng(42); /// NOLINT(cert-msc32-c,cert-msc51-cpp) deterministic benchmark input
    for (size_t start = 0; start < inputs.size(); start += disorder)
    {
        std::shuffle(inputs.begin() + start, inputs.begin() + std::min(start + disorder, inputs.size()), rng);
    }
    return inputs;
}

/// Does no work: measures the cost of the shared input counter alone (upper bound for any queue).
struct CounterOnly
{
    uint64_t maxValue = 0;

    bool emplace(const SequenceData&, uint64_t) { return false; }

    [[nodiscard]] uint64_t getCurrentValue() const { return 1; }
};

std::vector<int> parseList(std::string list)
{
    std::vector<int> values;
    while (!list.empty())
    {
        const auto comma = list.find(',');
        values.push_back(std::stoi(list.substr(0, comma)));
        list = comma == std::string::npos ? "" : list.substr(comma + 1);
    }
    return values;
}

void pinTo(std::thread::native_handle_type thread, int cpu)
{
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(cpu, &set);
    if (pthread_setaffinity_np(thread, sizeof(set), &set) != 0)
    {
        std::cerr << "cannot pin to CPU " << cpu << '\n';
        std::exit(1);
    }
}

template <typename Queue>
double run(const std::vector<Input>& inputs, int threads, const std::vector<int>& cpus)
{
    auto queue = std::make_unique<Queue>();
    std::atomic<uint64_t> next{0};
    std::atomic<int> ready{0};
    std::atomic<bool> go{false};
    std::atomic<uint64_t> sink{0};
    std::vector<std::thread> workers;
    workers.reserve(threads);
    for (int t = 0; t < threads; ++t)
    {
        workers.emplace_back(
            [&]
            {
                ready.fetch_add(1);
                while (!go.load(std::memory_order::acquire))
                {
                }
                uint64_t local = 0;
                for (uint64_t i; (i = next.fetch_add(1, std::memory_order::relaxed)) < inputs.size();)
                {
                    queue->emplace(inputs[i].data, inputs[i].value);
                    local += queue->getCurrentValue();
                }
                sink.fetch_add(local);
            });
        if (!cpus.empty())
        {
            pinTo(workers.back().native_handle(), cpus.at(t));
        }
    }
    while (ready.load() != threads)
    {
    }
    const auto start = std::chrono::steady_clock::now();
    go.store(true, std::memory_order::release);
    for (auto& worker : workers)
    {
        worker.join();
    }
    const auto seconds = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
    const auto expected = std::is_same_v<Queue, CounterOnly> ? 1 : std::ranges::max(inputs, {}, &Input::value).value;
    if (queue->getCurrentValue() != expected || sink.load() == 0)
    {
        std::cerr << "wrong final value " << queue->getCurrentValue() << ", expected " << expected << '\n';
        std::exit(1);
    }
    return static_cast<double>(inputs.size()) / seconds / 1e6;
}
}

int main(int argc, char** argv)
{
    const uint64_t sequences = argc > 1 ? std::stoull(argv[1]) : 2'000'000;
    const int runs = argc > 2 ? std::stoi(argv[2]) : 5;
    const std::vector<int> threadCounts = argc > 3 ? parseList(argv[3]) : std::vector<int>{1, 2, 4, 8, 16};
    const std::vector<int> cpus = argc > 4 ? parseList(argv[4]) : std::vector<int>{};
    if (!cpus.empty())
    {
        pinTo(pthread_self(), cpus.front());
    }

    struct Workload
    {
        std::string name;
        uint64_t chunks;
        uint64_t disorder;
    };
    const std::vector<Workload> workloads = {
        {"in-order", 1, 1},
        {"shuffled-1024", 1, 1024},
        {"chunked-4-shuffled-1024", 4, 1024},
    };

    std::cout << "impl,workload,threads,run,mops\n";
    for (const auto& workload : workloads)
    {
        const auto inputs = makeInputs(workload.chunks == 1 ? sequences : sequences / workload.chunks, workload.chunks, workload.disorder);
        for (const int threads : threadCounts)
        {
            for (int r = 0; r < runs; ++r)
            {
                std::cout << "counter-only," << workload.name << ',' << threads << ',' << r << ',' << run<CounterOnly>(inputs, threads, cpus)
                          << std::endl;
                std::cout << "legacy," << workload.name << ',' << threads << ',' << r << ','
                          << run<NES::Sequencing::Legacy::NonBlockingMonotonicSeqQueue<uint64_t>>(inputs, threads, cpus) << std::endl;
                std::cout << "ring," << workload.name << ',' << threads << ',' << r << ','
                          << run<NES::Sequencing::NonBlockingMonotonicSeqQueue<uint64_t>>(inputs, threads, cpus) << std::endl;
            }
        }
    }
    return 0;
}
