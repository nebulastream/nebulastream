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
#include <expected>
#include <memory>
#include <ostream>
#include <string>
#include <string_view>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/BackpressureHandler.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Util/Logger/Formatter.hpp>
#include <ErrorHandling.hpp>
#include <InferenceChannel.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

struct InferenceSinkConfig
{
    /// Id of the channel the `Inference` source of the same model operator takes the buffers from.
    std::string channel;

    static std::expected<InferenceSinkConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// The first half of a model operator that runs on the inference threads of its `Inference` source (optimizer.inference_threads):
/// hands each buffer, which already has the slots of the model's outputs, to the source without a copy.
class InferenceSink final : public Sink
{
public:
    static constexpr std::string_view NAME = "Inference";
    /// How long a full channel holds back a buffer.
    static constexpr auto RETRY_INTERVAL = std::chrono::milliseconds(1);

    explicit InferenceSink(const InferenceSinkConfig& config);

    void start(PipelineExecutionContext& pec) override { backpressureHandler.start(pec.newExternalBackpressureVoter()); }

    void stop(PipelineExecutionContext&) override;
    void execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pipelineExecutionContext) override;

    /// Large values go directly into memory that the model reads (pinned memory for a model on the GPU), if the source offers it.
    [[nodiscard]] std::shared_ptr<AbstractBufferProvider>
    getInputBufferProvider(const std::shared_ptr<AbstractBufferProvider>& general) const override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    std::ostream& toString(std::ostream& os) const override { return os << "InferenceSink(channelId: " << channelId << ")"; }

private:
    /// Once the source has stopped: drops what is still to be handed over and releases the query's sources.
    void dropRemaining(const TupleBuffer& buffer);

    std::string channelId;
    InferenceChannel::Lease channel;
    /// Several worker threads may run `execute` at once.
    std::atomic<bool> consumerGone = false;
    BackpressureHandler backpressureHandler;
};

}

FMT_OSTREAM(NES::InferenceSink);
