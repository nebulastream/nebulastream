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

/// Prototype: asynchronous inferences directly on TensorRT, without ONNX Runtime. TensorRT is not part of the build: it is loaded
/// with dlopen at the first use (NES_TENSORRT_LIBRARY, default libnvinfer.so.10), and only its API headers are in the tree
/// (thirdparty/tensorrt, version 10.9.0, the version of the library).
///
/// Why not ONNX Runtime's TensorRT provider: an ONNX Runtime session has one TensorRT execution context with its own copy of the
/// weights and its own activation memory. A context whose input shape changes plans again on the CPU (the mapper: 12.7 instead of
/// 4.9 ms per run), and a session per shape does not fit into the GPU's memory. Here, all contexts of a GPU share one engine (its
/// weights), and the contexts of a call slot share the slot's activation memory: a slot keeps one context per input shape, which
/// gets its shape once.
///
/// With NES_TENSORRT_CUDA_GRAPH=1, a context's second run captures its enqueue in a CUDA graph (thread-local capture mode, so that
/// the other threads are not affected), and later runs replay the graph with one launch instead of one launch per kernel. A graph
/// keeps the addresses of its capture: when a buffer of the slot moves, the slot's contexts capture again.

#include <NvInfer.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include <dlfcn.h>
#include <unistd.h>

#include <ErrorHandling.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include "GpuCommon.hpp"
#include "PinnedBuffers.hpp"

namespace NES
{

namespace
{
using Gpu::CudaRuntime;

class Logger final : public nvinfer1::ILogger
{
    void log(const Severity severity, const char* message) noexcept override
    {
        if (severity <= Severity::kWARNING)
        {
            std::cerr << "[TensorRT] " << message << '\n';
        }
    }
};

/// The process's TensorRT runtime, created at the first use.
nvinfer1::IRuntime& tensorRtRuntime()
{
    static Logger logger;
    static nvinfer1::IRuntime* const runtime = []
    {
        const char* configured = std::getenv("NES_TENSORRT_LIBRARY"); /// NOLINT(concurrency-mt-unsafe)
        const std::string library = configured != nullptr ? configured : "libnvinfer.so.10";
        void* handle = dlopen(library.c_str(), RTLD_NOW | RTLD_GLOBAL);
        if (handle == nullptr)
        {
            throw CannotLoadModel("Cannot load TensorRT from '{}': {}", library, dlerror()); /// NOLINT(concurrency-mt-unsafe)
        }
        using Create = void* (*)(void*, int32_t);
        auto* const create = reinterpret_cast<Create>(dlsym(handle, "createInferRuntime_INTERNAL")); /// NOLINT
        if (create == nullptr)
        {
            throw CannotLoadModel("'{}' has no createInferRuntime_INTERNAL", library);
        }
        auto* const created = static_cast<nvinfer1::IRuntime*>(create(&logger, NV_TENSORRT_VERSION));
        if (created == nullptr)
        {
            throw CannotLoadModel("'{}' cannot create a runtime of TensorRT version {}", library, NV_TENSORRT_VERSION);
        }
        return created;
    }();
    return *runtime;
}

size_t elementSize(const nvinfer1::DataType type)
{
    switch (type)
    {
        case nvinfer1::DataType::kFLOAT:
        case nvinfer1::DataType::kINT32:
            return 4;
        case nvinfer1::DataType::kHALF:
        case nvinfer1::DataType::kBF16:
            return 2;
        case nvinfer1::DataType::kINT8:
        case nvinfer1::DataType::kUINT8:
        case nvinfer1::DataType::kBOOL:
        case nvinfer1::DataType::kFP8:
            return 1;
        case nvinfer1::DataType::kINT64:
            return 8;
        default:
            throw InferenceRuntimeFailure("TensorRT tensor type {} is not supported", static_cast<int>(type));
    }
}

size_t elementCount(const nvinfer1::Dims& dims)
{
    size_t count = 1;
    for (int32_t index = 0; index < dims.nbDims; ++index)
    {
        count *= static_cast<size_t>(dims.d[index]);
    }
    return count;
}

/// Memory that grows on demand and is never given back while in use: GPU memory (cudaMalloc) or pinned host memory (cudaMallocHost).
/// cudaFree waits for all work on the GPU, so a buffer grows by a quarter more than needed.
struct Buffer
{
    void* data = nullptr;
    size_t capacity = 0;
    bool pinnedHost = false;

    /// Whether the buffer moved.
    bool reserve(const size_t bytes)
    {
        if (bytes <= capacity)
        {
            return false;
        }
        release();
        const auto size = std::max<size_t>(bytes + bytes / 4, 256);
        const auto& cuda = CudaRuntime::get();
        cuda.check(pinnedHost ? cuda.mallocHost(&data, size) : cuda.malloc(&data, size), pinnedHost ? "cudaMallocHost" : "cudaMalloc");
        capacity = size;
        return true;
    }

    void release()
    {
        if (data != nullptr)
        {
            const auto& cuda = CudaRuntime::get();
            pinnedHost ? cuda.freeHost(data) : cuda.free(data);
            data = nullptr;
            capacity = 0;
        }
    }
};

struct TensorRtEngine
{
    int device = 0;
    nvinfer1::ICudaEngine* engine = nullptr;
};

/// See the file comment. A call copies its inputs into pinned memory and from there to the GPU, enqueues the context of its input
/// shapes, enqueues the copies of the outputs to pinned memory and records an event, all on its slot's stream.
class TensorRtAsyncInference final : public AsyncInference
{
public:
    TensorRtAsyncInference(
        const std::filesystem::path& plan, const std::vector<TensorSpec>& inputs, const std::vector<TensorSpec>& outputs, const size_t calls)
        : name(plan.filename().string())
    {
        std::ifstream file(plan, std::ios::binary);
        const std::vector<char> data((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
        if (data.empty())
        {
            throw CannotLoadModel("Cannot read the TensorRT engine '{}'", plan.string());
        }
        const auto& cuda = CudaRuntime::get();
        const auto& devices = Gpu::gpuDevices();
        const auto used = std::min(devices.size(), std::max<size_t>(calls, 1));
        for (size_t index = 0; index < used; ++index)
        {
            const int device = std::stoi(devices[index]);
            cuda.check(cuda.setDevice(device), "cudaSetDevice");
            auto* engine = tensorRtRuntime().deserializeCudaEngine(data.data(), data.size());
            if (engine == nullptr)
            {
                throw CannotLoadModel("TensorRT cannot load the engine '{}' on GPU {}", plan.string(), device);
            }
            engines.push_back({device, engine});
        }
        const auto& engine = *engines.front().engine;
        std::vector<std::string> engineInputs;
        std::vector<std::string> engineOutputs;
        for (int32_t index = 0; index < engine.getNbIOTensors(); ++index)
        {
            const std::string tensor = engine.getIOTensorName(index);
            (engine.getTensorIOMode(tensor.c_str()) == nvinfer1::TensorIOMode::kINPUT ? engineInputs : engineOutputs).push_back(tensor);
            if (engine.isShapeInferenceIO(tensor.c_str()))
            {
                throw CannotLoadModel(
                    "TensorRT engine '{}' has the shape tensor '{}', whose values TensorRT needs on the host; it frees GPU memory in every "
                    "run (m5_det2_grid.py removes such an input)",
                    plan.string(),
                    tensor);
            }
        }
        const auto match = [&](const std::vector<TensorSpec>& registered, const std::vector<std::string>& available, const char* what)
        {
            if (registered.size() != available.size())
            {
                throw CannotLoadModel(
                    "TensorRT engine '{}' has {} {}, the registered model {}", plan.string(), available.size(), what, registered.size());
            }
            std::vector<std::string> matched;
            for (size_t index = 0; index < registered.size(); ++index)
            {
                const auto found = std::ranges::find(available, registered[index].name);
                matched.push_back(found != available.end() ? *found : available[index]);
            }
            return matched;
        };
        inputNames = match(inputs, engineInputs, "inputs");
        outputNames = match(outputs, engineOutputs, "outputs");
        for (const auto& tensor : inputNames)
        {
            inputShapes.push_back(engine.getTensorShape(tensor.c_str()));
            inputSizes.push_back(elementSize(engine.getTensorDataType(tensor.c_str())));
        }
        for (const auto& tensor : outputNames)
        {
            outputSizes.push_back(elementSize(engine.getTensorDataType(tensor.c_str())));
        }
        activationBytes = static_cast<size_t>(engine.getDeviceMemorySizeV2());

        slots.resize(std::max<size_t>(calls, 1));
        if (const char* trace = std::getenv("NES_INFERENCE_TRACE_DIR"); trace != nullptr && *trace != '\0') /// NOLINT(concurrency-mt-unsafe)
        {
            eventDirectory = trace;
        }
        for (size_t index = 0; index < slots.size(); ++index)
        {
            auto& slot = slots[index];
            slot.engine = index % engines.size();
            cuda.check(cuda.setDevice(engines[slot.engine].device), "cudaSetDevice");
            cuda.check(cuda.streamCreateWithFlags(&slot.stream, CudaRuntime::STREAM_NON_BLOCKING), "cudaStreamCreateWithFlags");
            cuda.check(cuda.eventCreateWithFlags(&slot.event, CudaRuntime::EVENT_DISABLE_TIMING), "cudaEventCreateWithFlags");
            slot.activation.reserve(activationBytes);
            slot.deviceInputs.resize(inputNames.size());
            slot.hostInputs.resize(inputNames.size(), Buffer{.pinnedHost = true});
            slot.deviceOutputs.resize(outputNames.size());
            slot.hostOutputs.resize(outputNames.size(), Buffer{.pinnedHost = true});
            slot.pinnedOutputs.resize(outputNames.size());
        }
        std::cerr << "[TensorRT] " << name << ": " << engines.size() << " GPUs, " << slots.size() << " call slots, activation memory "
                  << activationBytes / (1 << 20) << " MiB per slot\n";
    }

    TensorRtAsyncInference(const TensorRtAsyncInference&) = delete;
    TensorRtAsyncInference& operator=(const TensorRtAsyncInference&) = delete;
    TensorRtAsyncInference(TensorRtAsyncInference&&) = delete;
    TensorRtAsyncInference& operator=(TensorRtAsyncInference&&) = delete;

    ~TensorRtAsyncInference() override
    {
        const auto& cuda = CudaRuntime::get();
        size_t contexts = 0;
        for (auto& slot : slots)
        {
            if (slot.stream == nullptr)
            {
                continue;
            }
            cuda.setDevice(engines[slot.engine].device);
            cuda.streamSynchronize(slot.stream);
            contexts += slot.contexts.size();
            for (auto& context : slot.contexts)
            {
                if (context.graph != nullptr)
                {
                    cuda.graphExecDestroy(context.graph);
                }
                delete context.context; /// NOLINT(cppcoreguidelines-owning-memory) TensorRT objects are deleted with delete
            }
            for (auto* buffers : {&slot.deviceInputs, &slot.hostInputs, &slot.deviceOutputs, &slot.hostOutputs})
            {
                for (auto& buffer : *buffers)
                {
                    buffer.release();
                }
            }
            slot.activation.release();
            cuda.eventDestroy(slot.event);
            cuda.streamDestroy(slot.stream);
        }
        for (auto& engine : engines)
        {
            cuda.setDevice(engine.device);
            delete engine.engine; /// NOLINT(cppcoreguidelines-owning-memory)
        }
        if (Gpu::environmentNumber("NES_ONNXRUNTIME_STATS", 0) != 0 && runs > 0)
        {
            std::cerr << "[TensorRT] " << name << ": runs " << runs << ", contexts " << contexts << ", mean submit "
                      << static_cast<double>(submitNs) / static_cast<double>(runs) / 1e6 << " ms, of it after the launch mutex "
                      << static_cast<double>(lockedNs) / static_cast<double>(runs) / 1e6 << " ms, enqueue and output copies "
                      << static_cast<double>(enqueueNs) / static_cast<double>(runs) / 1e6 << " ms, CUDA graph captures " << captures << ", inputs direct "
                      << directInputs << ", copied " << copiedInputs << ", outputs direct "
                      << directOutputs << ", copied " << copiedOutputs << "\n";
        }
        writeEvents();
    }

    std::optional<size_t> trySubmit(const std::span<const std::span<const std::byte>> inputs) override
    {
        /// The free slot after the last one used, so that the calls spread over the GPUs.
        std::optional<size_t> free;
        for (size_t step = 0; step < slots.size(); ++step)
        {
            const auto index = (nextSlot + step) % slots.size();
            if (!slots[index].busy)
            {
                free = index;
                break;
            }
        }
        if (!free)
        {
            return std::nullopt;
        }
        nextSlot = *free + 1;
        auto& slot = slots[*free];
        const auto& engine = engines[slot.engine];
        const auto& cuda = CudaRuntime::get();
        const auto start = std::chrono::steady_clock::now();

        std::vector<nvinfer1::Dims> shapes;
        std::vector<int64_t> key;
        for (size_t index = 0; index < inputs.size(); ++index)
        {
            shapes.push_back(resolve(index, inputs[index].size()));
            key.insert(key.end(), shapes.back().d, shapes.back().d + shapes.back().nbDims);
            key.push_back(-1);
        }
        std::unique_lock<std::mutex> launching;
        if (Gpu::deviceLaunchLock())
        {
            launching = std::unique_lock(Gpu::deviceLaunchMutex(engine.device));
        }
        const auto locked = std::chrono::steady_clock::now();
        cuda.check(cuda.setDevice(engine.device), "cudaSetDevice");
        auto& context = contextFor(slot, key, shapes);
        const auto prepared = std::chrono::steady_clock::now();
        const auto generationBefore = slot.generation;
        bool hostGrew = false;
        for (size_t index = 0; index < inputs.size(); ++index)
        {
            const auto bytes = inputs[index].size();
            /// The GPU reads an input from a buffer of inputBuffers directly; the caller keeps it until the call is ready.
            const void* source = inputs[index].data();
            if (pinnedBuffers->contains(source))
            {
                ++directInputs;
            }
            else
            {
                hostGrew = slot.hostInputs[index].reserve(bytes) || hostGrew;
                std::memcpy(slot.hostInputs[index].data, source, bytes);
                source = slot.hostInputs[index].data;
                ++copiedInputs;
            }
            if (slot.deviceInputs[index].reserve(bytes))
            {
                ++slot.generation;
            }
            cuda.check(cuda.memcpyAsync(slot.deviceInputs[index].data, source, bytes, CudaRuntime::MEMCPY_HOST_TO_DEVICE,
                slot.stream), "cudaMemcpyAsync");
            context.context->setTensorAddress(inputNames[index].c_str(), slot.deviceInputs[index].data);
        }
        for (size_t index = 0; index < outputNames.size(); ++index)
        {
            if (slot.deviceOutputs[index].reserve(context.outputBytes[index]))
            {
                ++slot.generation;
            }
            /// The GPU writes a large output directly into a buffer for the next pipeline (takeOutput).
            slot.pinnedOutputs[index] = pinnedBuffers->tryGet(context.outputBytes[index]);
            if (slot.pinnedOutputs[index])
            {
                ++directOutputs;
            }
            else
            {
                hostGrew = slot.hostOutputs[index].reserve(context.outputBytes[index]) || hostGrew;
                ++copiedOutputs;
            }
            context.context->setTensorAddress(outputNames[index].c_str(), slot.deviceOutputs[index].data);
        }
        if (hostGrew || slot.generation != generationBefore)
        {
            logEvent(prepared, slot.generation != generationBefore ? "grow-device" : "grow-host", slot, key);
        }
        const auto beforeEnqueue = std::chrono::steady_clock::now();
        enqueue(slot, context);
        for (size_t index = 0; index < outputNames.size(); ++index)
        {
            if (context.outputBytes[index] > 0)
            {
                cuda.check(cuda.memcpyAsync(slot.hostOutput(index), slot.deviceOutputs[index].data, context.outputBytes[index],
                    CudaRuntime::MEMCPY_DEVICE_TO_HOST, slot.stream), "cudaMemcpyAsync");
            }
        }
        cuda.check(cuda.eventRecord(slot.event, slot.stream), "cudaEventRecord");
        const auto enqueued = std::chrono::steady_clock::now();
        lockedNs += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(enqueued - locked).count());
        enqueueNs += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(enqueued - beforeEnqueue).count());
        slot.outputBytes = context.outputBytes;
        slot.busy = true;
        ++runs;
        submitNs += static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start).count());
        return free;
    }

    std::function<std::optional<TupleBuffer>(size_t)> inputBuffers() override
    {
        return [buffers = pinnedBuffers](const size_t bytes) { return buffers->tryGet(bytes); };
    }

    bool ready(const size_t call) override
    {
        const auto& cuda = CudaRuntime::get();
        const auto status = cuda.eventQuery(slots.at(call).event);
        if (status == CudaRuntime::NOT_READY)
        {
            return false;
        }
        cuda.check(status, "cudaEventQuery");
        return true;
    }

    std::span<const std::byte> output(const size_t call, const size_t index) override
    {
        auto& slot = slots.at(call);
        return {static_cast<const std::byte*>(slot.hostOutput(index)), slot.outputBytes.at(index)};
    }

    std::optional<TupleBuffer> takeOutput(const size_t call, const size_t index) override
    {
        return std::exchange(slots.at(call).pinnedOutputs.at(index), std::nullopt);
    }

    void finish(const size_t call) override { slots.at(call).busy = false; }

private:
    struct Context
    {
        std::vector<int64_t> key;
        nvinfer1::IExecutionContext* context = nullptr;
        std::vector<size_t> outputBytes;
        /// With CUDA graphs: the runs so far, and the captured graph with the slot's generation at its capture.
        size_t enqueues = 0;
        void* graph = nullptr;
        uint64_t generation = 0;
    };

    struct Slot
    {
        size_t engine = 0;
        void* stream = nullptr;
        void* event = nullptr;
        Buffer activation;
        std::vector<Buffer> deviceInputs;
        std::vector<Buffer> hostInputs;
        std::vector<Buffer> deviceOutputs;
        std::vector<Buffer> hostOutputs;
        /// The target of a large output in place of hostOutputs, until the caller takes it.
        std::vector<std::optional<TupleBuffer>> pinnedOutputs;
        std::vector<Context> contexts;
        std::vector<size_t> outputBytes;
        bool busy = false;
        /// Counts the moves of the slot's GPU buffers (graphs captured before a move are stale).
        uint64_t generation = 0;

        void* hostOutput(const size_t index)
        {
            auto& pinned = pinnedOutputs.at(index);
            return pinned ? pinned->getAvailableMemoryArea().data() : hostOutputs.at(index).data;
        }
    };

    static bool cudaGraphs()
    {
        static const bool enabled = Gpu::environmentNumber("NES_TENSORRT_CUDA_GRAPH", 0) != 0;
        return enabled;
    }

    void enqueue(Slot& slot, Context& context)
    {
        const auto& cuda = CudaRuntime::get();
        auto* const stream = static_cast<cudaStream_t>(slot.stream);
        if (!cudaGraphs() || context.enqueues++ == 0)
        {
            /// Without graphs; with graphs, the first run lets TensorRT finish its setup outside a capture.
            const auto start = std::chrono::steady_clock::now();
            if (!context.context->enqueueV3(stream))
            {
                throw InferenceRuntimeFailure("TensorRT could not enqueue '{}'", name);
            }
            if (context.enqueues == 1)
            {
                logEvent(start, "first-run", slot, context.key);
            }
            return;
        }
        if (context.graph == nullptr || context.generation != slot.generation)
        {
            const auto start = std::chrono::steady_clock::now();
            const char* const kind = context.graph == nullptr ? "capture" : "recapture";
            if (context.graph != nullptr)
            {
                cuda.check(cuda.graphExecDestroy(context.graph), "cudaGraphExecDestroy");
                context.graph = nullptr;
            }
            cuda.check(cuda.streamBeginCapture(slot.stream, CudaRuntime::STREAM_CAPTURE_MODE_THREAD_LOCAL), "cudaStreamBeginCapture");
            const bool enqueued = context.context->enqueueV3(stream);
            void* graph = nullptr;
            cuda.check(cuda.streamEndCapture(slot.stream, &graph), "cudaStreamEndCapture");
            if (!enqueued)
            {
                cuda.graphDestroy(graph);
                throw InferenceRuntimeFailure("TensorRT could not enqueue '{}' in a CUDA graph capture", name);
            }
            cuda.check(cuda.graphInstantiate(&context.graph, graph, 0), "cudaGraphInstantiate");
            cuda.check(cuda.graphDestroy(graph), "cudaGraphDestroy");
            context.generation = slot.generation;
            ++captures;
            logEvent(start, kind, slot, context.key);
        }
        cuda.check(cuda.graphLaunch(context.graph, slot.stream), "cudaGraphLaunch");
    }

    /// The extents of input `index` for `bytes` bytes: the engine's shape, with its one dynamic extent (-1) from the size.
    [[nodiscard]] nvinfer1::Dims resolve(const size_t index, const size_t bytes) const
    {
        auto dims = inputShapes.at(index);
        size_t known = inputSizes[index];
        int32_t dynamic = -1;
        for (int32_t axis = 0; axis < dims.nbDims; ++axis)
        {
            if (dims.d[axis] < 0)
            {
                if (dynamic >= 0)
                {
                    throw InferenceRuntimeFailure("Input '{}' of '{}' has more than one dynamic extent", inputNames[index], name);
                }
                dynamic = axis;
            }
            else
            {
                known *= static_cast<size_t>(dims.d[axis]);
            }
        }
        if (dynamic >= 0)
        {
            dims.d[dynamic] = known > 0 ? static_cast<int64_t>(bytes / known) : 0;
        }
        if (elementCount(dims) * inputSizes[index] != bytes)
        {
            throw InferenceRuntimeFailure("Input '{}' of '{}' got {} bytes, which do not fit its shape", inputNames[index], name, bytes);
        }
        return dims;
    }

    /// The slot's context for these input shapes; a new one gets the shapes and the slot's activation memory.
    Context& contextFor(Slot& slot, const std::vector<int64_t>& key, const std::vector<nvinfer1::Dims>& shapes)
    {
        const auto found = std::ranges::find(slot.contexts, key, &Context::key);
        if (found != slot.contexts.end())
        {
            return *found;
        }
        const auto start = std::chrono::steady_clock::now();
        auto* context = engines[slot.engine].engine->createExecutionContext(nvinfer1::ExecutionContextAllocationStrategy::kUSER_MANAGED);
        if (context == nullptr)
        {
            throw InferenceRuntimeFailure("TensorRT cannot create an execution context of '{}'", name);
        }
        context->setDeviceMemoryV2(slot.activation.data, static_cast<int64_t>(activationBytes));
        for (size_t index = 0; index < shapes.size(); ++index)
        {
            if (!context->setInputShape(inputNames[index].c_str(), shapes[index]))
            {
                delete context; /// NOLINT(cppcoreguidelines-owning-memory)
                throw InferenceRuntimeFailure("Input '{}' of '{}' has a shape outside the engine's profile", inputNames[index], name);
            }
        }
        Context created{key, context, {}};
        for (size_t index = 0; index < outputNames.size(); ++index)
        {
            const auto dims = context->getTensorShape(outputNames[index].c_str());
            for (int32_t axis = 0; axis < dims.nbDims; ++axis)
            {
                if (dims.d[axis] < 0)
                {
                    delete context; /// NOLINT(cppcoreguidelines-owning-memory)
                    throw InferenceRuntimeFailure("Output '{}' of '{}' has a data-dependent shape", outputNames[index], name);
                }
            }
            created.outputBytes.push_back(elementCount(dims) * outputSizes[index]);
        }
        slot.contexts.push_back(std::move(created));
        logEvent(start, "context", slot, key);
        return slot.contexts.back();
    }

    /// With NES_INFERENCE_TRACE_DIR: the setup work on the launch thread, written to `trt-events-<model>-<pid>-<this>.csv` at the end.
    struct Event
    {
        double time;
        const char* kind;
        size_t slot;
        std::string shape;
        uint64_t nanoseconds;
    };
    std::optional<std::filesystem::path> eventDirectory;
    std::vector<Event> events;
    void logEvent(
        const std::chrono::steady_clock::time_point start, const char* kind, const Slot& slot, const std::vector<int64_t>& key)
    {
        if (!eventDirectory)
        {
            return;
        }
        const auto end = std::chrono::steady_clock::now();
        std::string shape;
        for (const auto extent : key)
        {
            shape += extent < 0 ? std::string("|") : (shape.empty() || shape.back() == '|' ? "" : "x") + std::to_string(extent);
        }
        events.push_back(
            {.time = std::chrono::duration<double>(start.time_since_epoch()).count(),
             .kind = kind,
             .slot = static_cast<size_t>(&slot - slots.data()),
             .shape = std::move(shape),
             .nanoseconds = static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count())});
    }
    void writeEvents() const
    {
        if (!eventDirectory || events.empty())
        {
            return;
        }
        std::error_code error;
        std::filesystem::create_directories(*eventDirectory, error);
        std::ofstream out(
            *eventDirectory
            / ("trt-events-" + std::filesystem::path(name).filename().string() + "-" + std::to_string(::getpid()) + "-"
               + std::to_string(reinterpret_cast<uintptr_t>(this)) + ".csv"));
        out << "time,kind,slot,shape,ms\n";
        for (const auto& event : events)
        {
            out << std::fixed << event.time << ',' << event.kind << ',' << event.slot << ',' << event.shape << ','
                << static_cast<double>(event.nanoseconds) / 1e6 << '\n';
        }
    }

    std::string name;
    std::vector<TensorRtEngine> engines;
    std::vector<std::string> inputNames;
    std::vector<std::string> outputNames;
    std::vector<nvinfer1::Dims> inputShapes;
    std::vector<size_t> inputSizes;
    std::vector<size_t> outputSizes;
    size_t activationBytes = 0;
    std::shared_ptr<Gpu::PinnedBuffers> pinnedBuffers = Gpu::PinnedBuffers::acquire();
    uint64_t directInputs = 0;
    uint64_t copiedInputs = 0;
    uint64_t directOutputs = 0;
    uint64_t copiedOutputs = 0;
    std::vector<Slot> slots;
    size_t nextSlot = 0;
    uint64_t runs = 0;
    uint64_t submitNs = 0;
    /// From taking the launch mutex (or from the start without it) to the end of the submit, and the enqueue with the output copies.
    uint64_t lockedNs = 0;
    uint64_t captures = 0;
    uint64_t enqueueNs = 0;
};

}

std::unique_ptr<AsyncInference> AsyncInference::createTensorRt(
    const std::filesystem::path& plan, const std::vector<TensorSpec>& inputs, const std::vector<TensorSpec>& outputs, const size_t calls)
{
    return std::make_unique<TensorRtAsyncInference>(plan, inputs, outputs, calls);
}

}
