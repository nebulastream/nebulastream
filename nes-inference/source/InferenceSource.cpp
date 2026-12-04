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

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception>
#include <list>
#include <thread>
#include <expected>
#include <filesystem>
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
#include <Util/Logger/Logger.hpp>
#include <Util/Strings.hpp>
#include <Util/EventTrace.hpp>
#include <ErrorHandling.hpp>
#include <Inference.hpp>
#include <InferenceChannel.hpp>
#include <InferenceLaunchThread.hpp>
#include <InferenceRuntime.hpp>

namespace NES
{

namespace
{
/// A list of positions; a single position arrives as a number.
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
const ConfigField<uint64_t> THREADS{
    Identifier::parse("THREADS"),
    "Number of concurrent inferences: inference threads on the CPU, calls at the same time on the GPU",
    [](const ConfigLiteral& literal) -> std::expected<uint64_t, Exception>
    {
        return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(
                [](const int64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (value < 1)
                    {
                        return std::unexpected{InvalidConfigParameter("An inference source needs at least one thread, not {}", value)};
                    }
                    return static_cast<uint64_t>(value);
                });
    }};
const ConfigField<std::string> DEVICE{
    Identifier::parse("DEVICE"),
    "Where the model runs: CPU (OpenVINO) or GPU (TensorRT)",
    [](const ConfigLiteral& literal) -> std::expected<std::string, Exception>
    {
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (value != "CPU" && value != "GPU")
                    {
                        return std::unexpected{InvalidConfigParameter("An inference source runs on CPU or GPU, not {}", value)};
                    }
                    return value;
                });
    },
    std::string{"CPU"},
    "CPU"};
const ConfigField<std::string> PRECISION{
    Identifier::parse("PRECISION"),
    "On the GPU: the precision of the TensorRT engine that is built from an .onnx file, FP32 or FP16",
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
    "On the GPU: the shapes of the dynamic inputs of an .onnx file, 'tensor:smallest,typical,largest;...'",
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

/// How many buffers the channel holds per inference thread, so that a thread finds the next buffer when it ends an inference. Each
/// queued buffer stays allocated, so more would only hold more data in memory.
constexpr size_t BUFFERS_PER_THREAD = 1;
}

Schema<QualifiedErasedConfigField, Ordered> InferenceSource::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("INFERENCE_SOURCE"), CHANNEL, MODEL, INPUTS, OUTPUTS, THREADS, DEVICE, PRECISION, SHAPES);
}

std::expected<InferenceSourceConfig, Exception> InferenceSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    return InferenceSourceConfig{
        .channel = config.get(CHANNEL),
        .model = config.get(MODEL),
        .inputs = config.get(INPUTS),
        .outputs = config.get(OUTPUTS),
        .threads = config.get(THREADS),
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
        slots.push_back({.offset = tupleSize, .nullable = type.nullable, .varSized = type.type == DataType::Type::VARSIZED});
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

CompiledModel InferenceSource::importedModel() const
{
    auto imported = importModelCached(config.model);
    if (!imported)
    {
        throw CannotLoadModel("Failed to import model '{}': {}", config.model, imported.error().message);
    }
    auto compiled = compileModel(*imported);
    if (!compiled)
    {
        throw CannotLoadModel("Failed to compile model '{}': {}", config.model, compiled.error().message);
    }
    return std::move(*compiled);
}

std::unique_ptr<AsyncInference> InferenceSource::openOnGpu() const
{
    const std::filesystem::path model(config.model);
    if (model.extension() == ".plan")
    {
        /// The names of the tensors are only in the engine: its tensors map to the fields by position.
        return AsyncInference::createTensorRt(
            model, std::vector<TensorSpec>(inputs.size()), std::vector<TensorSpec>(outputs.size()), {}, config.threads);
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
    const auto imported = importedModel();
    return AsyncInference::createTensorRt(model, imported.getInputs(), imported.getOutputs(), options, config.threads);
}

void InferenceSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    bufferProvider = std::move(provider);
    if (config.device == "GPU")
    {
        asyncInference = openOnGpu();
    }
    else
    {
        const auto shared = SharedInferenceModel::compile(importedModel(), config.threads);
        runtimes.resize(config.threads);
        for (auto& runtime : runtimes)
        {
            runtime.setup(shared);
        }
    }

    channel.emplace(config.channel, InferenceChannel::Role::SOURCE);
    (*channel)->setCapacity(config.threads * BUFFERS_PER_THREAD);
    if (asyncInference)
    {
        /// One launch thread drives the models of all sources.
        workers = 1;
        launchThread = InferenceLaunchThread::acquire();
        (*channel)->setListener(
            [weak = std::weak_ptr(launchThread)]
            {
                if (const auto thread = weak.lock())
                {
                    thread->wake();
                }
            });
        (*channel)->setInputBuffers(asyncInference->inputBuffers());
        launchStep = launchThread->add([this] { return stepAsync(); });
        return;
    }
    workers = config.threads;
    threads.reserve(config.threads);
    for (size_t index = 0; index < runtimes.size(); ++index)
    {
        threads.emplace_back([this, index](const std::stop_token& stopToken) { run(index, stopToken); });
    }
}

void InferenceSource::close()
{
    for (auto& thread : threads)
    {
        thread.request_stop();
    }
    /// Joins the threads before the channel, the runtimes and the results they use go away.
    threads.clear();
    if (launchStep)
    {
        launchThread->remove(*launchStep);
        launchStep.reset();
    }
    launchThread.reset();
    /// Waits for the calls on the GPU, which may still read the pending buffers.
    asyncInference.reset();
    asyncCalls.clear();
    pendingBuffers.clear();
    if (channel)
    {
        channel->release();
        channel.reset();
    }
    const std::scoped_lock lock(mutex);
    results.clear();
}

void InferenceSource::run(const size_t index, const std::stop_token& stopToken)
{
    auto& runtime = runtimes[index];
    while (!stopToken.stop_requested())
    {
        {
            std::unique_lock lock(mutex);
            resultSpace.wait(lock, stopToken, [this] { return results.size() < config.threads || failure; });
            if (stopToken.stop_requested() || failure)
            {
                break;
            }
        }
        auto popped = (*channel)->pop(stopToken);
        if (!popped.buffer)
        {
            if (popped.ended)
            {
                break;
            }
            continue;
        }
        uint64_t began = 0;
        NES_EVENT({
            (*channel)->trace->taken(EventTrace::keyOf(*popped.buffer));
            began = (*channel)->trace->time();
        })
        try
        {
            inferBuffer(runtime, *popped.buffer);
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
            return;
        }
        {
            uint64_t finished = 0;
            NES_EVENT({
                finished = (*channel)->trace->time();
                (*channel)->trace->answered(EventTrace::keyOf(*popped.buffer), index, began, began, finished);
                finished = (*channel)->trace->time();
            })
            const std::scoped_lock lock(mutex);
            results.push_back({.buffer = std::move(*popped.buffer), .finished = finished});
        }
        resultReady.notify_one();
    }
    {
        const std::scoped_lock lock(mutex);
        ++endedThreads;
    }
    resultReady.notify_all();
}

InferenceLaunchThread::StepResult InferenceSource::stepAsync()
{
    const auto rowAddress = [this](TupleBuffer& buffer, const uint64_t row)
    { return buffer.getAvailableMemoryArea<std::byte>().data() + (row * tupleSize); };
    const auto value = [](std::byte* record, const FieldSlot& slot) { return record + slot.offset + (slot.nullable ? 1 : 0); };

    bool progress = false;
    try
    {
        /// Finished calls: write their outputs into their rows.
        for (auto call = asyncCalls.begin(); call != asyncCalls.end();)
        {
            if (!asyncInference->ready(call->id))
            {
                ++call;
                continue;
            }
            auto& buffer = call->owner->buffer;
            NES_EVENT(if (call->submitted != 0) {
                /// The GPU reports how long it was busy with the call, not when. The call ended at most one poll ago.
                const auto ended = EventTrace::now();
                const auto busy = asyncInference->gpuNanoseconds(call->id);
                (*channel)->trace->answered(
                    EventTrace::keyOf(buffer),
                    call->id,
                    call->submitted,
                    busy ? std::max(call->submitted, ended - std::min(*busy, ended)) : 0,
                    busy ? ended : 0);
            })
            std::byte* const record = rowAddress(buffer, call->row);
            for (size_t index = 0; index < outputs.size(); ++index)
            {
                const auto& slot = outputs[index];
                if (slot.nullable)
                {
                    *(record + slot.offset) = std::byte{0};
                }
                const auto output = asyncInference->output(call->id, index);
                auto taken = asyncInference->takeOutput(call->id, index);
                const auto access = taken ? TupleBufferRef::attachVarSized(buffer, std::move(*taken), output.size())
                                          : TupleBufferRef::writeVarSized(buffer, *bufferProvider, output);
                std::memcpy(value(record, slot), &access, sizeof(access));
            }
            asyncInference->finish(call->id);
            --call->owner->outstanding;
            call = asyncCalls.erase(call);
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
                uint64_t finished = 0;
                NES_EVENT(finished = (*channel)->trace->time();)
                const std::scoped_lock lock(mutex);
                results.push_back({.buffer = std::move(entry->buffer), .finished = finished});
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
                    /// As the threads of the synchronous path: no new buffer while `threads` results wait for the next
                    /// pipeline, so that a fast model does not pile up buffers before a slower one. nextBuffer wakes the launch
                    /// thread when it takes a result.
                    const std::scoped_lock lock(mutex);
                    if (results.size() + pendingBuffers.size() >= config.threads)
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
                NES_EVENT((*channel)->trace->taken(EventTrace::keyOf(*popped.buffer));)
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
            uint64_t submitted = 0;
            NES_EVENT(submitted = (*channel)->trace->time();)
            const auto id = asyncInference->trySubmit(data);
            if (!id)
            {
                break;
            }
            asyncCalls.push_back({.id = *id, .owner = open, .row = open->nextRow, .submitted = submitted});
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
    if (channelEnded && pendingBuffers.empty() && asyncCalls.empty())
    {
        {
            const std::scoped_lock lock(mutex);
            ++endedThreads;
        }
        resultReady.notify_all();
        return {.progress = true, .inFlight = false, .done = true};
    }
    return {.progress = progress, .inFlight = !asyncCalls.empty(), .done = false};
}

void InferenceSource::inferBuffer(InferenceRuntime& runtime, TupleBuffer& buffer) const
{
    auto* const rows = buffer.getAvailableMemoryArea<std::byte>().data();
    const bool varSizedInput = !inputs.empty() && inputs.front().varSized;
    const bool varSizedOutput = !outputs.empty() && outputs.front().varSized;
    for (uint64_t row = 0; row < buffer.getNumberOfTuples(); ++row)
    {
        std::byte* const record = rows + (row * tupleSize);
        const auto value = [record](const FieldSlot& slot) { return record + slot.offset + (slot.nullable ? 1 : 0); };

        if (varSizedInput)
        {
            for (size_t index = 0; index < inputs.size(); ++index)
            {
                VariableSizedAccess access;
                std::memcpy(&access, value(inputs[index]), sizeof(access));
                const auto data = TupleBufferRef::loadAssociatedVarSizedValue(buffer, access);
                runtime.setInput(index, data.data(), data.size());
            }
        }
        else
        {
            auto* const staging = runtime.getStagingBuffer();
            for (size_t index = 0; index < inputs.size(); ++index)
            {
                std::memcpy(staging + (index * sizeof(float)), value(inputs[index]), sizeof(float));
            }
            runtime.setInput(0, staging, runtime.getStagingSize());
        }

        runtime.infer();

        for (size_t index = 0; index < outputs.size(); ++index)
        {
            const auto& slot = outputs[index];
            if (slot.nullable)
            {
                *(record + slot.offset) = std::byte{0};
            }
            if (varSizedOutput)
            {
                const auto access = TupleBufferRef::writeVarSized(buffer, *bufferProvider, runtime.getOutput(index));
                std::memcpy(value(slot), &access, sizeof(access));
            }
            else
            {
                std::memcpy(value(slot), runtime.getOutput(0).data() + (index * sizeof(float)), sizeof(float));
            }
        }
    }
}

std::optional<TupleBuffer> InferenceSource::nextBuffer(const std::stop_token& stopToken)
{
    std::unique_lock lock(mutex);
    resultReady.wait(lock, stopToken, [this] { return !results.empty() || failure || endedThreads == workers; });
    if (failure)
    {
        std::rethrow_exception(failure);
    }
    if (results.empty())
    {
        return std::nullopt;
    }
    auto [buffer, finished] = std::move(results.front());
    results.pop_front();
    NES_EVENT(EventTrace::sourceState.handoffFinished = finished;)
    resultSpace.notify_one();
    if (launchThread)
    {
        launchThread->wake();
    }
    return buffer;
}

std::ostream& InferenceSource::toString(std::ostream& str) const
{
    return str << "InferenceSource(channelId: " << config.channel << ", model: " << config.model << ", threads: " << config.threads << ", device: " << config.device << ")";
}

}
