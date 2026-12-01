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
#include <fmt/format.h>
#include <unistd.h>
#include <system_error>
#include <fstream>
#include <cstdlib>
#include <chrono>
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
#include <ErrorHandling.hpp>
#include <Inference.hpp>
#include <InferenceChannel.hpp>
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
    "Number of concurrent inferences: inference threads, and streams of the one compiled model",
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
    "Where the model runs: CPU (OpenVINO) or GPU (ONNX Runtime with CUDA, for models from .onnx files)",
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
const ConfigField<uint64_t> SESSIONS{
    Identifier::parse("SESSIONS"),
    "On the GPU: most ONNX Runtime sessions of the model, one per input shape in use; 0 for the default",
    [](const ConfigLiteral& literal) -> std::expected<uint64_t, Exception>
    {
        return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(
                [](const int64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (value < 0)
                    {
                        return std::unexpected{InvalidConfigParameter("An inference source cannot have {} sessions", value)};
                    }
                    return static_cast<uint64_t>(value);
                });
    },
    uint64_t{0},
    "0"};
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
    return createConfigSchema(Identifier::parse("INFERENCE_SOURCE"), CHANNEL, MODEL, INPUTS, OUTPUTS, THREADS, DEVICE, SESSIONS);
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
        .sessions = config.get(SESSIONS)};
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

void InferenceSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    bufferProvider = std::move(provider);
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
    /// On the GPU, the model's ONNX file: the registered file, or for a model registered from another format (a TensorFlow
    /// SavedModel directory), an ONNX file of the same name next to it. Without one, the model runs on the CPU.
    std::filesystem::path modelPath(config.model);
    if (modelPath.extension() != ".onnx")
    {
        modelPath = std::filesystem::path(modelPath.string() + ".onnx");
    }
    const bool onGpu = config.device == "GPU" && std::filesystem::is_regular_file(modelPath);
    if (config.device == "GPU" && !onGpu)
    {
        NES_WARNING("Model '{}' has no ONNX file and runs on the CPU", config.model);
    }
    /// On the GPU, one thread drives up to `threads` inferences at the same time (NES_INFERENCE_ASYNC=0: one thread per inference).
    const bool varSized = (inputs.empty() || inputs.front().varSized) && (outputs.empty() || outputs.front().varSized);
    /// Prototype: with NES_INFERENCE_TENSORRT=1, a model with a TensorRT engine file `<model>.onnx.plan` runs directly on TensorRT.
    const std::filesystem::path plan(modelPath.string() + ".plan");
    const char* direct = std::getenv("NES_INFERENCE_TENSORRT"); /// NOLINT(concurrency-mt-unsafe)
    std::shared_ptr<const SharedInferenceModel> shared;
    if (onGpu && varSized && direct != nullptr && std::string_view(direct) == "1" && std::filesystem::is_regular_file(plan))
    {
        asyncInference = AsyncInference::createTensorRt(plan, compiled->getInputs(), compiled->getOutputs(), config.threads);
    }
    else
    {
        shared = onGpu ? SharedInferenceModel::compileOnnxCuda(modelPath, *compiled, config.sessions) : SharedInferenceModel::compile(*compiled, config.threads);
        if (onGpu && varSized)
        {
            asyncInference = AsyncInference::createOnnxCuda(shared, config.threads);
        }
    }
    if (!asyncInference)
    {
        runtimes.resize(config.threads);
        for (auto& runtime : runtimes)
        {
            runtime.setup(shared);
        }
    }

    if (const char* trace = std::getenv("NES_INFERENCE_TRACE_DIR"); trace != nullptr && *trace != '\0') /// NOLINT(concurrency-mt-unsafe)
    {
        traceDirectory = trace;
        tracedBuffers.resize(asyncInference ? 1 : config.threads);
    }
    channel.emplace(config.channel, InferenceChannel::Role::SOURCE);
    (*channel)->setCapacity(config.threads * BUFFERS_PER_THREAD);
    if (asyncInference)
    {
        threads.emplace_back([this](const std::stop_token& stopToken) { runAsync(stopToken); });
        return;
    }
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
    asyncInference.reset();
    if (traceDirectory && channel)
    {
        writeTrace();
        traceDirectory.reset();
    }
    if (channel)
    {
        channel->release();
        channel.reset();
    }
    const std::scoped_lock lock(mutex);
    results.clear();
}

namespace
{
/// Seconds on the steady clock, the same in all sources of a process.
double traceNow()
{
    return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}
}

void InferenceSource::writeTrace()
{
    std::error_code error;
    std::filesystem::create_directories(*traceDirectory, error);
    const auto stem = std::filesystem::path(config.model).filename().string();
    const auto path = std::filesystem::path(*traceDirectory) / fmt::format("{}-{}-{}.csv", stem, ::getpid(), fmt::ptr(this));
    std::ofstream out(path);
    out << "kind,thread,start,end,rows,queued\n";
    for (const auto& perThread : tracedBuffers)
    {
        for (const auto& traced : perThread)
        {
            out << fmt::format("wait,{},{:.6f},{:.6f},0,{}\n", traced.thread, traced.waitStart, traced.taken, traced.queued);
            out << fmt::format("infer,{},{:.6f},{:.6f},{},0\n", traced.thread, traced.taken, traced.inferred, traced.rows);
        }
    }
    for (const auto& [ready, passed] : tracedResults)
    {
        out << fmt::format("result,0,{:.6f},{:.6f},0,0\n", ready, passed);
    }
    out << fmt::format("refused,0,0,0,{},0\n", (*channel)->refusedPushes());
}

void InferenceSource::run(const size_t index, const std::stop_token& stopToken)
{
    auto& runtime = runtimes[index];
    while (!stopToken.stop_requested())
    {
        const auto waitStart = traceDirectory ? traceNow() : 0.0;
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
        const auto taken = traceDirectory ? traceNow() : 0.0;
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
        if (traceDirectory)
        {
            tracedBuffers[index].push_back(
                {.thread = index,
                 .waitStart = waitStart,
                 .taken = taken,
                 .inferred = traceNow(),
                 .rows = popped.buffer->getNumberOfTuples(),
                 .queued = popped.queued});
        }
        {
            const std::scoped_lock lock(mutex);
            results.push_back(std::move(*popped.buffer));
            if (traceDirectory)
            {
                resultReadyTimes.push_back(traceNow());
            }
        }
        resultReady.notify_one();
    }
    {
        const std::scoped_lock lock(mutex);
        ++endedThreads;
    }
    resultReady.notify_all();
}

void InferenceSource::runAsync(const std::stop_token& stopToken)
{
    /// A buffer whose rows are being inferred; std::list keeps it in place while others come and go.
    struct Pending
    {
        TupleBuffer buffer;
        uint64_t nextRow = 0;
        size_t outstanding = 0;
        double waitStart = 0;
        double taken = 0;
        size_t queued = 0;
    };
    struct Call
    {
        size_t id;
        std::list<Pending>::iterator owner;
        uint64_t row;
    };
    std::list<Pending> pending;
    std::vector<Call> calls;
    bool ended = false;
    double waitStart = traceDirectory ? traceNow() : 0.0;

    const auto rowAddress = [this](TupleBuffer& buffer, const uint64_t row)
    { return buffer.getAvailableMemoryArea<std::byte>().data() + (row * tupleSize); };
    const auto value = [](std::byte* record, const FieldSlot& slot) { return record + slot.offset + (slot.nullable ? 1 : 0); };

    try
    {
        while (!stopToken.stop_requested())
        {
            bool progress = false;
            /// Finished calls: write their outputs into their rows.
            for (auto call = calls.begin(); call != calls.end();)
            {
                if (!asyncInference->ready(call->id))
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
                    const auto access = TupleBufferRef::writeVarSized(buffer, *bufferProvider, asyncInference->output(call->id, index));
                    std::memcpy(value(record, slot), &access, sizeof(access));
                }
                asyncInference->finish(call->id);
                --call->owner->outstanding;
                call = calls.erase(call);
                progress = true;
            }
            /// Buffers whose rows are all done go on, in the order they end.
            for (auto entry = pending.begin(); entry != pending.end();)
            {
                if (entry->outstanding > 0 || entry->nextRow < entry->buffer.getNumberOfTuples())
                {
                    ++entry;
                    continue;
                }
                if (traceDirectory)
                {
                    tracedBuffers[0].push_back(
                        {.thread = 0,
                         .waitStart = entry->waitStart,
                         .taken = entry->taken,
                         .inferred = traceNow(),
                         .rows = entry->buffer.getNumberOfTuples(),
                         .queued = entry->queued});
                }
                {
                    const std::scoped_lock lock(mutex);
                    results.push_back(std::move(entry->buffer));
                    if (traceDirectory)
                    {
                        resultReadyTimes.push_back(traceNow());
                    }
                }
                resultReady.notify_one();
                entry = pending.erase(entry);
                progress = true;
            }
            /// New calls while sessions are free: the next rows of the pending buffers, then new buffers from the channel.
            while (true)
            {
                auto open = std::ranges::find_if(pending, [](const Pending& entry) { return entry.nextRow < entry.buffer.getNumberOfTuples(); });
                if (open == pending.end())
                {
                    if (ended)
                    {
                        break;
                    }
                    {
                        /// As the threads of the synchronous path: no new buffer while `threads` results wait for the next
                        /// pipeline, so that a fast model does not pile up buffers before a slower one.
                        const std::scoped_lock lock(mutex);
                        if (results.size() + pending.size() >= config.threads)
                        {
                            break;
                        }
                    }
                    auto popped = (*channel)->tryPop();
                    if (!popped.buffer)
                    {
                        ended = popped.ended;
                        break;
                    }
                    pending.push_back(
                        {.buffer = std::move(*popped.buffer),
                         .waitStart = waitStart,
                         .taken = traceDirectory ? traceNow() : 0.0,
                         .queued = popped.queued});
                    waitStart = traceDirectory ? traceNow() : 0.0;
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
                const auto id = asyncInference->trySubmit(data);
                if (!id)
                {
                    break;
                }
                calls.push_back({.id = *id, .owner = open, .row = open->nextRow});
                ++open->nextRow;
                ++open->outstanding;
                progress = true;
            }
            if (ended && pending.empty() && calls.empty())
            {
                break;
            }
            if (!progress)
            {
                bool resultsFull = false;
                {
                    const std::scoped_lock lock(mutex);
                    resultsFull = results.size() >= config.threads;
                }
                if (calls.empty() && pending.empty() && !resultsFull)
                {
                    /// Nothing in flight: wait for the next buffer.
                    auto popped = (*channel)->pop(stopToken);
                    if (popped.buffer)
                    {
                        pending.push_back(
                            {.buffer = std::move(*popped.buffer),
                             .waitStart = waitStart,
                             .taken = traceDirectory ? traceNow() : 0.0,
                             .queued = popped.queued});
                        waitStart = traceDirectory ? traceNow() : 0.0;
                    }
                    else
                    {
                        ended = popped.ended;
                    }
                }
                else
                {
                    /// Calls in flight: check them again shortly (a GPU inference takes milliseconds).
                    std::this_thread::sleep_for(std::chrono::microseconds(100));
                }
            }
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
        return;
    }
    {
        const std::scoped_lock lock(mutex);
        ++endedThreads;
    }
    resultReady.notify_all();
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
    resultReady.wait(lock, stopToken, [this] { return !results.empty() || failure || endedThreads == threads.size(); });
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
    resultSpace.notify_one();
    if (traceDirectory && !resultReadyTimes.empty())
    {
        tracedResults.emplace_back(resultReadyTimes.front(), traceNow());
        resultReadyTimes.pop_front();
    }
    return buffer;
}

std::ostream& InferenceSource::toString(std::ostream& str) const
{
    return str << "InferenceSource(model: " << config.model << ", threads: " << config.threads << ", device: " << config.device << ")";
}

}
