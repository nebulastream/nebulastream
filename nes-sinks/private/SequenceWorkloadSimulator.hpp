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

#include <cstdint>
#include <random>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>

namespace NES
{

/// Sequencing metadata the network sink assigns to a single outgoing buffer.
struct SequencingMetadata
{
    OriginId originId;
    SequenceNumber sequenceNumber;
    SequenceNumber predecessor;
    ChunkNumber chunkNumber;
    bool lastChunk;

    bool operator==(const SequencingMetadata&) const = default;
};

/// Benchmarking tool that simulates different sequencing workloads from within a network sink. The sink reassigns the
/// metadata of every buffer it sends downstream in send order, independent of the metadata the buffer carried before.
///
/// 1. Origins: every buffer gets an origin id drawn uniformly at random from [1, O].
/// 2. Chunks: every sequence number (SN) of an origin consists of exactly N chunks. Chunk numbers are assigned
///    incrementally in arrival order, starting at INITIAL_CHUNK_NUMBER. The N-th chunk is marked as the last chunk.
/// 3. Out-of-orderness: per origin we track a low watermark (LWM), the highest SN up to which all SNs are complete.
///    A new buffer is assigned to an SN drawn uniformly at random among the incomplete SNs in [LWM + 1, LWM + R].
///    Once LWM + 1 is complete, the LWM advances (as far as possible). R = 1 yields in-order SNs.
///
/// At end of stream, finalize() returns the metadata of empty closing buffers that complete every pending SN, i.e.,
/// every SN in [LWM + 1, highest assigned SN] that does not have all N chunks yet. A closing buffer carries the next
/// chunk number of its SN and is marked as the last chunk.
///
/// Not thread-safe: the network sink only uses it while it holds its backpressure handler lock, or during stop.
class SequenceWorkloadSimulator
{
public:
    SequenceWorkloadSimulator(const WorkloadSimulationConfiguration& configuration, uint64_t seed);

    /// Assigns sequencing metadata to the next buffer.
    [[nodiscard]] SequencingMetadata next();

    /// Returns the metadata of the closing buffers required to complete all pending SNs of all origins.
    /// Afterward, the simulator holds no pending SNs anymore.
    [[nodiscard]] std::vector<SequencingMetadata> finalize();

private:
    struct OriginState
    {
        /// All SNs <= lowWatermark are complete.
        uint64_t lowWatermark = SequenceNumber::INITIAL - 1;
        /// Highest SN that got at least one chunk assigned (lowWatermark if none).
        uint64_t highestAssigned = SequenceNumber::INITIAL - 1;
        /// Number of complete SNs within [LWM + 1, LWM + R]. LWM + 1 is never complete, so this is at most R - 1.
        uint64_t completeInRange = 0;
        /// Ring buffer of size R, holding the number of chunks assigned to SN s at index s % R, for s in [LWM + 1, LWM + R].
        std::vector<uint64_t> assignedChunks;
    };

    [[nodiscard]] static SequenceNumber predecessorOf(uint64_t sequenceNumber);

    uint64_t chunksPerSequence;
    uint64_t outOfOrderRange;
    std::vector<OriginState> origins;
    std::mt19937_64 rng;
};

}
