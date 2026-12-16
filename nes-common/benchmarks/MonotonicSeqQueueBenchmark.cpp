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
/// Output: CSV lines "impl,workload,threads,run,mops".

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

template <typename Queue>
double run(const std::vector<Input>& inputs, int threads)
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
    const auto expected = std::ranges::max(inputs, {}, &Input::value).value;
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
    std::vector<int> threadCounts = {1, 2, 4, 8, 16};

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
                std::cout << "legacy," << workload.name << ',' << threads << ',' << r << ','
                          << run<NES::Sequencing::Legacy::NonBlockingMonotonicSeqQueue<uint64_t>>(inputs, threads) << std::endl;
                std::cout << "ring," << workload.name << ',' << threads << ',' << r << ','
                          << run<NES::Sequencing::NonBlockingMonotonicSeqQueue<uint64_t>>(inputs, threads) << std::endl;
            }
        }
    }
    return 0;
}
