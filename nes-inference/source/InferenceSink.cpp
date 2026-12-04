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

#include <InferenceSink.hpp>

#include <expected>
#include <optional>
#include <chrono>
#include <cstddef>
#include <memory>
#include <string>
#include <utility>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/Sink.hpp>
#include <Util/EventTrace.hpp>
#include <ErrorHandling.hpp>
#include <InferenceChannel.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{

namespace
{
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization,cert-err58-cpp)
const ConfigField<std::string> CHANNEL{
    Identifier::parse("CHANNEL"),
    "Id of the channel the Inference source of the same model operator takes the buffers from",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); }};
}

Schema<QualifiedErasedConfigField, Ordered> InferenceSink::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("INFERENCE_SINK"), CHANNEL);
}

std::expected<InferenceSinkConfig, Exception> InferenceSinkConfig::fromConfig(const InstantiatedConfig& config)
{
    return InferenceSinkConfig{.channel = config.get(CHANNEL)};
}

InferenceSink::InferenceSink(const InferenceSinkConfig& config)
    : channelId(config.channel), channel(config.channel, InferenceChannel::Role::SINK)
{
}

namespace
{
/// Takes unpooled buffers from the model's own memory while it has some, and all else from the general provider.
class ModelInputBufferProvider final : public AbstractBufferProvider
{
public:
    ModelInputBufferProvider(InferenceChannel::InputBuffers inputBuffers, std::shared_ptr<AbstractBufferProvider> general)
        : inputBuffers(std::move(inputBuffers)), general(std::move(general))
    {
    }

    BufferManagerType getBufferManagerType() const override { return general->getBufferManagerType(); }

    size_t getBufferSize() const override { return general->getBufferSize(); }

    size_t getNumOfPooledBuffers() const override { return general->getNumOfPooledBuffers(); }

    size_t getNumOfUnpooledBuffers() const override { return general->getNumOfUnpooledBuffers(); }

    TupleBuffer getBufferBlocking() override { return general->getBufferBlocking(); }

    std::optional<TupleBuffer> getBufferNoBlocking() override { return general->getBufferNoBlocking(); }

    std::optional<TupleBuffer> getBufferWithTimeout(const std::chrono::milliseconds timeout) override
    {
        return general->getBufferWithTimeout(timeout);
    }

    std::optional<TupleBuffer> getUnpooledBuffer(const size_t bufferSize) override
    {
        if (auto buffer = inputBuffers(bufferSize))
        {
            return buffer;
        }
        return general->getUnpooledBuffer(bufferSize);
    }

private:
    InferenceChannel::InputBuffers inputBuffers;
    std::shared_ptr<AbstractBufferProvider> general;
};
}

std::shared_ptr<AbstractBufferProvider> InferenceSink::getInputBufferProvider(const std::shared_ptr<AbstractBufferProvider>& general) const
{
    auto inputBuffers = channel->getInputBuffers();
    return inputBuffers ? std::make_shared<ModelInputBufferProvider>(std::move(inputBuffers), general) : nullptr;
}

/// Only a graceful stop gets here. A hard stop skips it, and the lease removes the channel if no source ever attached.
void InferenceSink::stop(PipelineExecutionContext&)
{
    channel->close();
}

void InferenceSink::execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pipelineExecutionContext)
{
    if (consumerGone)
    {
        dropRemaining(inputTupleBuffer);
        return;
    }
    auto currentBuffer = std::optional(inputTupleBuffer);
    while (currentBuffer)
    {
        NES_EVENT(const auto sending = channel->trace->sending();)
        switch (channel->tryPush(*currentBuffer))
        {
            case InferenceChannel::PushResult::PUSHED:
                NES_EVENT(channel->trace->sent(EventTrace::keyOf(*currentBuffer), sending);)
                currentBuffer = backpressureHandler.onSuccess(*currentBuffer);
                break;
            case InferenceChannel::PushResult::FULL:
                if (const auto retry = backpressureHandler.onFull(*currentBuffer))
                {
                    pipelineExecutionContext.repeatTask(*retry, RETRY_INTERVAL);
                }
                return;
            case InferenceChannel::PushResult::CONSUMER_GONE:
                /// The query is stopping or has failed. Retrying would keep this half of the query running forever.
                consumerGone = true;
                dropRemaining(*currentBuffer);
                return;
        }
    }
}

void InferenceSink::dropRemaining(const TupleBuffer& buffer)
{
    /// Reports the buffer as taken, and every buffer the handler hands on after it.
    for (auto next = std::optional(buffer); next; next = backpressureHandler.onSuccess(*next))
    {
    }
}

}
