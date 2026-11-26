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

#include <SequenceWorkloadSimulator.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <random>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

SequenceWorkloadSimulator::SequenceWorkloadSimulator(const WorkloadSimulationConfiguration& configuration, const uint64_t seed)
    : chunksPerSequence(configuration.chunksPerSequence), outOfOrderRange(configuration.outOfOrderRange), rng(seed)
{
    PRECONDITION(configuration.numberOfOrigins > 0, "Workload simulation requires at least one origin");
    PRECONDITION(configuration.chunksPerSequence > 0, "Workload simulation requires at least one chunk per sequence number");
    PRECONDITION(configuration.outOfOrderRange > 0, "Workload simulation requires an out-of-order range of at least one");

    origins.resize(configuration.numberOfOrigins);
    for (auto& origin : origins)
    {
        origin.assignedChunks.assign(outOfOrderRange, 0);
    }
}

SequenceNumber SequenceWorkloadSimulator::predecessorOf(const uint64_t sequenceNumber)
{
    return sequenceNumber == SequenceNumber::INITIAL ? INVALID_SEQ_NUMBER : SequenceNumber(sequenceNumber - 1);
}

SequencingMetadata SequenceWorkloadSimulator::next()
{
    /// 1. Pick the origin
    const size_t originIndex = origins.size() == 1 ? 0 : std::uniform_int_distribution<size_t>(0, origins.size() - 1)(rng);
    auto& origin = origins[originIndex];

    /// 2. Pick the k-th incomplete SN within [LWM + 1, LWM + R]. LWM + 1 is always incomplete, so there is at least one.
    const uint64_t incompleteInRange = outOfOrderRange - origin.completeInRange;
    INVARIANT(incompleteInRange > 0, "There must be at least one incomplete sequence number in the out-of-order range");
    uint64_t remaining = incompleteInRange == 1 ? 0 : std::uniform_int_distribution<uint64_t>(0, incompleteInRange - 1)(rng);

    uint64_t sequenceNumber = origin.lowWatermark + 1;
    for (; sequenceNumber <= origin.lowWatermark + outOfOrderRange; ++sequenceNumber)
    {
        if (origin.assignedChunks[sequenceNumber % outOfOrderRange] < chunksPerSequence)
        {
            if (remaining == 0)
            {
                break;
            }
            --remaining;
        }
    }
    INVARIANT(sequenceNumber <= origin.lowWatermark + outOfOrderRange, "Failed to find an incomplete sequence number");

    /// 3. Assign the next chunk of the picked SN
    auto& chunks = origin.assignedChunks[sequenceNumber % outOfOrderRange];
    ++chunks;
    const bool lastChunk = chunks == chunksPerSequence;
    const SequencingMetadata metadata{
        .originId = OriginId(originIndex + 1),
        .sequenceNumber = SequenceNumber(sequenceNumber),
        .predecessor = predecessorOf(sequenceNumber),
        .chunkNumber = ChunkNumber(ChunkNumber::INITIAL + chunks - 1),
        .lastChunk = lastChunk};
    origin.highestAssigned = std::max(origin.highestAssigned, sequenceNumber);

    /// 4. Advance the LWM as far as possible. Slots leaving the range are reused by SNs entering it.
    if (lastChunk)
    {
        ++origin.completeInRange;
        while (origin.assignedChunks[(origin.lowWatermark + 1) % outOfOrderRange] == chunksPerSequence)
        {
            origin.assignedChunks[(origin.lowWatermark + 1) % outOfOrderRange] = 0;
            ++origin.lowWatermark;
            --origin.completeInRange;
        }
    }
    return metadata;
}

std::vector<SequencingMetadata> SequenceWorkloadSimulator::finalize()
{
    std::vector<SequencingMetadata> closingBuffers;
    for (size_t originIndex = 0; originIndex < origins.size(); ++originIndex)
    {
        auto& origin = origins[originIndex];
        for (uint64_t sequenceNumber = origin.lowWatermark + 1; sequenceNumber <= origin.highestAssigned; ++sequenceNumber)
        {
            const auto chunks = origin.assignedChunks[sequenceNumber % outOfOrderRange];
            if (chunks < chunksPerSequence)
            {
                /// SNs without any chunk (skipped by out-of-order assignment) are closed by a single empty last chunk.
                closingBuffers.push_back(SequencingMetadata{
                    .originId = OriginId(originIndex + 1),
                    .sequenceNumber = SequenceNumber(sequenceNumber),
                    .predecessor = predecessorOf(sequenceNumber),
                    .chunkNumber = ChunkNumber(ChunkNumber::INITIAL + chunks),
                    .lastChunk = true});
            }
        }
        std::ranges::fill(origin.assignedChunks, 0);
        origin.lowWatermark = origin.highestAssigned;
        origin.completeInRange = 0;
    }
    return closingBuffers;
}

}
