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

#include <atomic>
#include <chrono>
#include <cstddef>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <unordered_map>
#include <vector>
#include <Configurations/Descriptor.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/BackpressureHandler.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>
#include <folly/Synchronized.h>
#include <nes-network-bindings/lib.h>
#include <rust/cxx.h>
#include <BackpressureChannel.hpp>
#include <PipelineExecutionContext.hpp>
#include <RegionStrategy.hpp>

namespace NES
{
struct SequencingMetadata;

class NetworkSink final : public Sink
{
public:
    constexpr static auto BACKPRESSURE_RETRY_INTERVAL = std::chrono::milliseconds(10);

    static const std::string& name()
    {
        static const std::string Instance = "Network";
        return Instance;
    }

    NetworkSink(
        BackpressureController backpressureController,
        const SinkDescriptor& sinkDescriptor,
        const SinkRuntimeConfiguration& runtimeConfiguration = {});
    ~NetworkSink() override;

    NetworkSink(const NetworkSink&) = delete;
    NetworkSink& operator=(const NetworkSink&) = delete;
    NetworkSink(NetworkSink&&) = delete;
    NetworkSink& operator=(NetworkSink&&) = delete;

    void start(PipelineExecutionContext& pipelineExecutionContext) override;
    void execute(const TupleBuffer& inputBuffer, PipelineExecutionContext& pec) override;
    /// Hands the marker to the sender channel, which tracks it for the epoch completion but never sends it.
    void processEpochEndMarker(const TupleBuffer& marker, PipelineExecutionContext& pec) override;
    void stop(PipelineExecutionContext& pec) override;

    static DescriptorConfig::Config validateAndFormat(std::unordered_map<std::string, std::string> config);

protected:
    std::ostream& toString(std::ostream& str) const override;

private:
    /// State of the sequencing workload simulation (benchmarking only, see SequenceWorkloadSimulator). Defined in NetworkSink.cpp.
    struct WorkloadSimulation;

    /// Serializes and tries to hand a single buffer to the sender channel.
    /// With an enabled workload simulation, the buffer is sent with simulated sequencing metadata instead of its own.
    SendResult trySend(TupleBuffer& currentBuffer);
    /// Serializes and tries to hand a single buffer to the sender channel, optionally overriding its sequencing metadata.
    SendResult sendBuffer(TupleBuffer& currentBuffer, const SequencingMetadata* metadataOverride);
    /// Sends the empty buffers that complete all pending simulated sequence numbers before the stop is propagated.
    /// Returns false if the sender channel is full and stop has to be retried.
    bool sendClosingBuffers(PipelineExecutionContext& pec);

    size_t tupleSize;
    /// False when this sink receives a buffer produced by an output formatter (e.g. CSV/JSON, via
    /// defer_output_formatter -- see QueryDecomposition.cpp), whose getNumberOfTuples() holds the
    /// actual byte length written, not a row count (OutputFormatterBufferRef has no fixed tuple size).
    /// Native (fixed-row) buffers, by contrast, need getNumberOfTuples() * tupleSize to get the byte length.
    bool isNativeFormat;
    folly::Synchronized<std::vector<TupleBuffer>> bufferBacklog;
    BackpressureHandler backpressureHandler;
    std::optional<rust::Box<SenderNetworkService>> server;
    std::optional<rust::Box<SenderDataChannel>> channel;
    std::string channelId;
    std::string connectionAddr;
    std::string thisConnection;
    size_t senderQueueSize;
    size_t maxPendingAcks;
    bool isRegionBridge;
    /// Strategy of the region this channel leaves
    RegionStrategy regionStrategy;
    std::atomic_bool closed;
    std::atomic_bool sentStop;
    /// Only set if the workload simulation is enabled in the worker configuration.
    std::unique_ptr<WorkloadSimulation> workloadSimulation;
};

/// NOLINTBEGIN(cert-err58-cpp)
struct ConfigParametersNetworkSink
{
    static inline const DescriptorConfig::ConfigParameter<std::string> DATA_ENDPOINT{
        "DATA_ENDPOINT",
        std::nullopt,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(DATA_ENDPOINT, config); }};

    static inline const DescriptorConfig::ConfigParameter<std::string> BIND{
        "BIND",
        std::nullopt,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(BIND, config); }};

    static inline const DescriptorConfig::ConfigParameter<std::string> CHANNEL{
        "CHANNEL",
        std::nullopt,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(CHANNEL, config); }};

    /// Per-channel sender queue size override. 0 means use the worker-level default.
    static inline const DescriptorConfig::ConfigParameter<size_t> SENDER_QUEUE_SIZE{
        "SENDER_QUEUE_SIZE",
        size_t{0},
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(SENDER_QUEUE_SIZE, config); }};

    /// Per-channel max pending acks override. 0 means use the worker-level default.
    static inline const DescriptorConfig::ConfigParameter<size_t> MAX_PENDING_ACKS{
        "MAX_PENDING_ACKS",
        size_t{0},
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(MAX_PENDING_ACKS, config); }};

    static inline const DescriptorConfig::ConfigParameter<bool> IS_REGION_BRIDGE{
        "IS_REGION_BRIDGE",
        false,
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(IS_REGION_BRIDGE, config); }};

    /// Strategy of the region this channel leaves (the upstream region of a region bridge).
    static inline const DescriptorConfig::ConfigParameter<std::string> REGION_STRATEGY{
        "REGION_STRATEGY",
        std::string(toString(RegionStrategy::BACKUP_ONLY)),
        [](const std::unordered_map<std::string, std::string>& config) -> std::optional<std::string>
        {
            auto value = DescriptorConfig::tryGet(REGION_STRATEGY, config);
            if (value)
            {
                fromString(*value); /// check
            }
            return value;
        }};

    /// Set by QueryDecomposition.cpp's connect() to the real sink's format type when defer_output_formatter
    /// applies to this channel (e.g. "CSV"), otherwise left at the default "NATIVE". NetworkSink::execute()
    /// uses this to decide whether getNumberOfTuples() is a row count (NATIVE: multiply by tupleSize to get
    /// the byte length) or already a byte length (any other format: an output-formatted buffer has no fixed
    /// row size -- see OutputFormatterBufferRef).
    static inline const DescriptorConfig::ConfigParameter<std::string> OUTPUT_FORMAT{
        "OUTPUT_FORMAT",
        "NATIVE",
        [](const std::unordered_map<std::string, std::string>& config) { return DescriptorConfig::tryGet(OUTPUT_FORMAT, config); }};

    static inline std::unordered_map<std::string, DescriptorConfig::ConfigParameterContainer> parameterMap
        = DescriptorConfig::createConfigParameterContainerMap(
            SinkDescriptor::parameterMap, DATA_ENDPOINT, CHANNEL, BIND, SENDER_QUEUE_SIZE, MAX_PENDING_ACKS, IS_REGION_BRIDGE,
            REGION_STRATEGY, OUTPUT_FORMAT);
};

/// NOLINTEND(cert-err58-cpp)

}
