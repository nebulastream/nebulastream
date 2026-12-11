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

#include <InferenceSource.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <expected>
#include <filesystem>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <ranges>
#include <span>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <Inference.hpp>
#include <InferenceChannel.hpp>
#include <InferenceLaunchThread.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <StableHlo.hpp>

namespace NES
{

namespace
{
/// A list of positions. A single position arrives as a number.
std::expected<std::string, Exception> positionList(const ConfigLiteral& literal)
{
    if (const auto* position = std::get_if<int64_t>(&literal))
    {
        return std::to_string(*position);
    }
    return NES::tryGetOr<std::string>(literal, expectedType<std::string>());
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization,cert-err58-cpp)
const ConfigField<std::string> CHANNEL{
    Identifier::parse("CHANNEL"),
    "Id of the channel the Inference sink of the same model operator hands its buffers to",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); }};
const ConfigField<std::string> MODEL{
    Identifier::parse("MODEL"),
    "The file the model was registered from",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); }};
const ConfigField<std::string> INPUTS{
    Identifier::parse("INPUTS"), "Comma-separated positions of the model's input fields among the fields of the buffers", positionList};
const ConfigField<std::string> OUTPUTS{
    Identifier::parse("OUTPUTS"), "Comma-separated positions of the model's output fields among the fields of the buffers", positionList};
const ConfigField<uint64_t> CONCURRENT_CALLS{
    Identifier::parse("CONCURRENT_CALLS"),
    "The most inferences on the GPU at the same time",
    [](const ConfigLiteral& literal) -> std::expected<uint64_t, Exception>
    {
        return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(
                [](const int64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (value < 1)
                    {
                        return std::unexpected{
                            InvalidConfigParameter("An inference source needs at least one concurrent call, not {}", value)};
                    }
                    return static_cast<uint64_t>(value);
                });
    }};
const ConfigField<std::string> DEVICE{
    Identifier::parse("DEVICE"),
    "Where the model runs: GPU (TensorRT) or TPU (PJRT)",
    [](const ConfigLiteral& literal) -> std::expected<std::string, Exception>
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (value != "GPU" && value != "TPU")
                    {
                        return std::unexpected{InvalidConfigParameter("An inference source runs on the GPU or the TPU, not {}", value)};
                    }
                    return value;
                });
    },
    std::string{"GPU"},
    "GPU"};
const ConfigField<std::string> PRECISION{
    Identifier::parse("PRECISION"),
    "The precision of the TensorRT engine that is built from an .onnx file, FP32 or FP16",
    [](const ConfigLiteral& literal) -> std::expected<std::string, Exception>
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (value != "FP32" && value != "FP16")
                    {
                        return std::unexpected{InvalidConfigParameter("The precision of a model is FP32 or FP16, not {}", value)};
                    }
                    return value;
                });
    },
    std::string{"FP32"},
    "FP32"};
const ConfigField<std::string> SHAPES{
    Identifier::parse("SHAPES"),
    "The shapes of the dynamic inputs of an .onnx file, 'tensor:smallest,typical,largest;...'",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{},
    ""};

/// NOLINTEND(bugprone-throwing-static-initialization,cert-err58-cpp)

std::vector<uint64_t> parsePositions(const std::string& list)
{
    std::vector<uint64_t> positions;
    for (const auto part : std::views::split(list, ','))
    {
        const std::string text(part.begin(), part.end());
        if (const auto position = from_chars<uint64_t>(text))
        {
            positions.push_back(*position);
        }
        else
        {
            throw InvalidConfigParameter("Invalid field position '{}' in '{}'", text, list);
        }
    }
    return positions;
}
}

Schema<QualifiedErasedConfigField, Ordered> InferenceSource::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("INFERENCE_SOURCE"), CHANNEL, MODEL, INPUTS, OUTPUTS, CONCURRENT_CALLS, DEVICE, PRECISION, SHAPES);
}

std::expected<InferenceSourceConfig, Exception> InferenceSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    return InferenceSourceConfig{
        .channel = config.get(CHANNEL),
        .model = config.get(MODEL),
        .inputs = config.get(INPUTS),
        .outputs = config.get(OUTPUTS),
        .concurrentCalls = config.get(CONCURRENT_CALLS),
        .device = config.get(DEVICE),
        .precision = config.get(PRECISION),
        .shapes = config.get(SHAPES)};
}

InferenceSource::InferenceSource(const InferenceSourceConfig& config, const SourceDescriptor& sourceDescriptor) : config(config)
{
    /// The row layout: the fields one after the other, each with a leading null byte if it is nullable (see LowerSchemaProvider).
    std::vector<FieldSlot> slots;
    for (const auto& field : sourceDescriptor.getSchema())
    {
        const auto& type = field.getDataType();
        slots.push_back({.offset = tupleSize, .nullable = type.nullable});
        tupleSize += type.getSizeInBytesWithNull();
    }
    const auto select = [&](const std::string& list)
    {
        return parsePositions(list) | std::views::transform([&](const uint64_t position) { return slots.at(position); })
            | std::ranges::to<std::vector>();
    };
    inputs = select(config.inputs);
    outputs = select(config.outputs);
}

InferenceSource::~InferenceSource()
{
    close();
}

Source::FillTupleBufferResult InferenceSource::fillTupleBuffer(TupleBuffer&, const std::stop_token&)
{
    throw NotImplemented("The inference source provides its own buffers");
}

std::unique_ptr<AsyncInference> InferenceSource::openOnDevice() const
{
    const std::filesystem::path model(config.model);
    if (config.device == "TPU")
    {
        auto signature = parseStableHloSignature(readStableHloModule(model));
        if (!signature)
        {
            throw CannotLoadModel("Model '{}': {}", config.model, signature.error());
        }
        return AsyncInference::createPjrt(model, signature->inputs, signature->outputs, config.concurrentCalls);
    }
    if (model.extension() == ".plan")
    {
        /// The names of the tensors are only in the engine: its tensors map to the fields by position.
        return AsyncInference::createTensorRt(
            model, std::vector<TensorSpec>(inputs.size()), std::vector<TensorSpec>(outputs.size()), {}, config.concurrentCalls);
    }
    TensorRtOptions options{.fp16 = config.precision == "FP16", .shapes = {}};
    if (!config.shapes.empty())
    {
        auto shapes = parseShapeRanges(config.shapes);
        if (!shapes)
        {
            throw InvalidConfigParameter("Model option SHAPES: {}", shapes.error());
        }
        options.shapes = std::move(*shapes);
    }
    const auto imported = importModel(model);
    if (!imported)
    {
        throw CannotLoadModel("Failed to import model '{}': {}", config.model, imported.error().message);
    }
    return AsyncInference::createTensorRt(model, imported->getInputs(), imported->getOutputs(), options, config.concurrentCalls);
}

void InferenceSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    bufferProvider = std::move(provider);
    inference = openOnDevice();

    channel.emplace(config.channel, InferenceChannel::Role::SOURCE);
    /// One queued buffer per call slot, so that the launch thread finds the next buffer when a slot becomes free. Each queued buffer
    /// stays allocated, so more would only hold more data in memory.
    (*channel)->setCapacity(config.concurrentCalls);
    launchThread = InferenceLaunchThread::acquire();
    (*channel)->setListener(
        [weak = std::weak_ptr(launchThread)]
        {
            if (const auto thread = weak.lock())
            {
                thread->wake();
            }
        });
    /// The pipeline in front writes large values straight into pinned memory, from which the GPU reads them without a copy on the host.
    (*channel)->setInputBuffers(inference->inputBuffers());
    launchStep = launchThread->add([this] { return step(); });
}

void InferenceSource::close()
{
    if (launchStep)
    {
        launchThread->remove(*launchStep);
        launchStep.reset();
    }
    launchThread.reset();
    /// Waits for the calls on the GPU, which may still read the pending buffers.
    inference.reset();
    calls.clear();
    pendingBuffers.clear();
    if (channel)
    {
        channel->release();
        channel.reset();
    }
    const std::scoped_lock lock(mutex);
    results.clear();
}

InferenceLaunchThread::StepResult InferenceSource::step()
{
    const auto rowAddress
        = [this](TupleBuffer& buffer, const uint64_t row) { return buffer.getAvailableMemoryArea<std::byte>().data() + (row * tupleSize); };
    const auto value = [](std::byte* record, const FieldSlot& slot) { return record + slot.offset + (slot.nullable ? 1 : 0); };

    bool progress = false;
    try
    {
        /// Finished calls: write their outputs into their rows.
        for (auto call = calls.begin(); call != calls.end();)
        {
            if (!inference->ready(call->id))
            {
                ++call;
                continue;
            }
            auto& buffer = call->owner->buffer;
            std::byte* const record = rowAddress(buffer, call->row);
            for (size_t index = 0; index < outputs.size(); ++index)
            {
                const auto& slot = outputs[index];
                if (slot.nullable)
                {
                    *(record + slot.offset) = std::byte{0};
                }
                /// A large output is already in a pinned buffer that the GPU wrote into: the row takes it as a child, without a copy.
                const auto output = inference->output(call->id, index);
                auto taken = inference->takeOutput(call->id, index);
                const auto access = taken ? TupleBufferRef::attachVarSized(buffer, std::move(*taken), output.size())
                                          : TupleBufferRef::writeVarSized(buffer, *bufferProvider, output);
                std::memcpy(value(record, slot), &access, sizeof(access));
            }
            inference->finish(call->id);
            --call->owner->outstanding;
            call = calls.erase(call);
            progress = true;
        }
        /// Buffers whose rows are all done go on, in the order they end.
        for (auto entry = pendingBuffers.begin(); entry != pendingBuffers.end();)
        {
            if (entry->outstanding > 0 || entry->nextRow < entry->buffer.getNumberOfTuples())
            {
                ++entry;
                continue;
            }
            {
                const std::scoped_lock lock(mutex);
                results.push_back(std::move(entry->buffer));
            }
            resultReady.notify_one();
            entry = pendingBuffers.erase(entry);
            progress = true;
        }
        /// New calls while call slots are free: the next rows of the pending buffers, then new buffers from the channel.
        while (true)
        {
            auto open = std::ranges::find_if(
                pendingBuffers, [](const PendingBuffer& entry) { return entry.nextRow < entry.buffer.getNumberOfTuples(); });
            if (open == pendingBuffers.end())
            {
                if (channelEnded)
                {
                    break;
                }
                {
                    /// No new buffer while `concurrentCalls` buffers are in the source: when the plan downstream applies backpressure
                    /// and the source thread stops taking results, the source stops as well, so the channel fills and the sink in
                    /// front sees it full. nextBuffer wakes the launch thread when it takes a result.
                    const std::scoped_lock lock(mutex);
                    if (results.size() + pendingBuffers.size() >= config.concurrentCalls)
                    {
                        break;
                    }
                }
                auto popped = (*channel)->tryPop();
                if (!popped.buffer)
                {
                    channelEnded = popped.ended;
                    break;
                }
                pendingBuffers.push_back({.buffer = std::move(*popped.buffer)});
                progress = true;
                continue;
            }
            std::byte* const record = rowAddress(open->buffer, open->nextRow);
            std::vector<std::span<const std::byte>> data;
            data.reserve(inputs.size());
            for (const auto& slot : inputs)
            {
                VariableSizedAccess access;
                std::memcpy(&access, value(record, slot), sizeof(access));
                data.push_back(TupleBufferRef::loadAssociatedVarSizedValue(open->buffer, access));
            }
            const auto id = inference->trySubmit(data);
            if (!id)
            {
                break;
            }
            calls.push_back({.id = *id, .owner = open, .row = open->nextRow});
            ++open->nextRow;
            ++open->outstanding;
            progress = true;
        }
    }
    catch (...)
    {
        {
            const std::scoped_lock lock(mutex);
            if (!failure)
            {
                failure = std::current_exception();
            }
        }
        resultReady.notify_all();
        return {.progress = true, .inFlight = false, .done = true};
    }
    if (channelEnded && pendingBuffers.empty() && calls.empty())
    {
        {
            const std::scoped_lock lock(mutex);
            ended = true;
        }
        resultReady.notify_all();
        return {.progress = true, .inFlight = false, .done = true};
    }
    return {.progress = progress, .inFlight = !calls.empty(), .done = false};
}

std::optional<TupleBuffer> InferenceSource::nextBuffer(const std::stop_token& stopToken)
{
    std::unique_lock lock(mutex);
    resultReady.wait(lock, stopToken, [this] { return !results.empty() || failure || ended; });
    if (failure)
    {
        std::rethrow_exception(failure);
    }
    if (results.empty())
    {
        return std::nullopt;
    }
    auto buffer = std::move(results.front());
    results.pop_front();
    lock.unlock();
    launchThread->wake();
    return buffer;
}

std::ostream& InferenceSource::toString(std::ostream& str) const
{
    return str << "InferenceSource(channelId: " << config.channel << ", model: " << config.model
               << ", concurrent calls: " << config.concurrentCalls << ")";
}

}
