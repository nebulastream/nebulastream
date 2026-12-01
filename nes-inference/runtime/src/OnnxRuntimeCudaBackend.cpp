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

/// Prototype: a shared model on the GPU through ONNX Runtime's CUDA execution provider. ONNX Runtime is not part of the build:
/// it is loaded with dlopen at the first use (NES_ONNXRUNTIME_LIBRARY), and only its API headers are in the tree
/// (thirdparty/onnxruntime, version 1.22.0, the version of the library).

#define ORT_API_MANUAL_INIT
#include <onnxruntime_cxx_api.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <thread>
#include <type_traits>
#include <optional>
#include <utility>
#include <vector>

#include <dlfcn.h>

#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <RuntimeBackend.hpp>
#include <SharedInferenceModelImpl.hpp>

namespace NES
{

namespace
{

/// A number from the environment, or `fallback` if the variable is not set or no number.
size_t environmentNumber(const char* name, const size_t fallback)
{
    const char* value = std::getenv(name); /// NOLINT(concurrency-mt-unsafe)
    if (value == nullptr)
    {
        return fallback;
    }
    char* end = nullptr;
    const auto parsed = std::strtoull(value, &end, 10);
    return end != value ? static_cast<size_t>(parsed) : fallback;
}

/// With NES_ONNXRUNTIME_SERIALIZE=1, all GPU runs of the process (all models) take this lock: one run at a time.
std::mutex& serializeMutex()
{
    static std::mutex mutex;
    return mutex;
}

bool serializeRuns()
{
    static const bool serialize = environmentNumber("NES_ONNXRUNTIME_SERIALIZE", 0) != 0;
    return serialize;
}

/// Prototype: with NES_ONNXRUNTIME_TENSORRT=1, GPU sessions run on ONNX Runtime's TensorRT provider (subgraphs TensorRT cannot
/// take stay on the CUDA provider). NES_TENSORRT_FP16=1 allows half precision (not for a model with `<model>.trt-fp32`, see
/// tensorRtFp16). Engines and timing caches go to
/// NES_TENSORRT_CACHE (default ~/.cache/nes/tensorrt); they depend on the GPU and the TensorRT version.
bool useTensorRt()
{
    static const bool tensorRt = environmentNumber("NES_ONNXRUNTIME_TENSORRT", 0) != 0;
    return tensorRt;
}

std::string tensorRtCache()
{
    const char* configured = std::getenv("NES_TENSORRT_CACHE"); /// NOLINT(concurrency-mt-unsafe)
    if (configured != nullptr)
    {
        return configured;
    }
    const char* home = std::getenv("HOME"); /// NOLINT(concurrency-mt-unsafe)
    return std::string(home != nullptr ? home : "/tmp") + "/.cache/nes/tensorrt";
}

/// The optimization profile of a model with dynamic inputs: the file `<model>.trt-profiles` next to the model, three lines
/// (min, opt, max) in the syntax of ONNX Runtime's trt_profile_*_shapes (e.g. "image:1x184320,hw:192x320"; for a shape
/// tensor such as hw, the extents are its values). Empty without the file: TensorRT then builds for the shapes it sees.
std::vector<std::string> tensorRtProfiles(const std::filesystem::path& model)
{
    std::ifstream file(model.string() + ".trt-profiles");
    std::vector<std::string> lines;
    for (std::string line; std::getline(file, line);)
    {
        if (!line.empty())
        {
            lines.push_back(line);
        }
    }
    if (!lines.empty() && lines.size() != 3)
    {
        throw CannotLoadModel("'{}.trt-profiles' needs three lines (min, opt, max), it has {}", model.string(), lines.size());
    }
    return lines;
}

/// Half precision for a model on TensorRT: NES_TENSORRT_FP16=1, unless the file `<model>.trt-fp32` exists next to the model.
/// A model whose results overflow or underflow in half precision (e.g. a normalization by a sum of small weights) keeps
/// single precision this way while the other models of the query use half precision.
bool tensorRtFp16(const std::filesystem::path& model)
{
    return environmentNumber("NES_TENSORRT_FP16", 0) != 0 && !std::filesystem::exists(model.string() + ".trt-fp32");
}

/// Prototype: with NES_TENSORRT_CUDA_GRAPH=1, the TensorRT sessions capture their kernel launches in a CUDA graph and replay it.
/// TensorRT sets kernel attributes (cuFuncSetAttribute) during each enqueue, which takes a lock of the GPU's CUDA context that the
/// launches of all other sessions on that GPU take as well: with several sessions per GPU, the launches wait for each other (the
/// mapper's throughput on one GPU fell from 154 to 109 calls/s with 2 to 7 sessions). A replay is one launch. ONNX Runtime 1.22
/// gives correct results only for the input shape of a session's first graph, so each session keeps one input shape.
bool tensorRtCudaGraph()
{
    static const bool enabled = useTensorRt() && environmentNumber("NES_TENSORRT_CUDA_GRAPH", 0) != 0;
    return enabled;
}


/// Prototype: the GPUs that the session pools spread over, NES_ONNXRUNTIME_DEVICES (e.g. "0,1"; default "0"). The k-th
/// session of a model's pool runs on the (k mod n)-th device.
const std::vector<std::string>& gpuDevices()
{
    static const std::vector<std::string> devices = []
    {
        std::vector<std::string> parsed;
        const char* configured = std::getenv("NES_ONNXRUNTIME_DEVICES"); /// NOLINT(concurrency-mt-unsafe)
        std::string_view rest = configured != nullptr ? configured : "0";
        while (!rest.empty())
        {
            const auto comma = rest.find(',');
            const auto item = rest.substr(0, comma);
            if (!item.empty())
            {
                parsed.emplace_back(item);
            }
            rest = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
        }
        if (parsed.empty())
        {
            parsed.emplace_back("0");
        }
        return parsed;
    }();
    return devices;
}

/// Loads ONNX Runtime once per process and initializes its C++ API.
void loadOnnxRuntime()
{
    static std::once_flag once;
    std::call_once(
        once,
        []
        {
            const char* configured = std::getenv("NES_ONNXRUNTIME_LIBRARY"); /// NOLINT(concurrency-mt-unsafe)
            const std::string library = configured != nullptr ? configured : "libonnxruntime.so.1.22.0";
            /// RTLD_GLOBAL, as ONNX Runtime's provider libraries resolve its symbols.
            void* handle = dlopen(library.c_str(), RTLD_NOW | RTLD_GLOBAL);
            if (handle == nullptr)
            {
                throw CannotLoadModel("Cannot load ONNX Runtime from '{}': {}", library, dlerror()); /// NOLINT(concurrency-mt-unsafe)
            }
            using GetApiBase = const OrtApiBase* (*)();
            auto* const getApiBase = reinterpret_cast<GetApiBase>(dlsym(handle, "OrtGetApiBase")); /// NOLINT
            if (getApiBase == nullptr)
            {
                throw CannotLoadModel("'{}' has no OrtGetApiBase", library);
            }
            const OrtApi* api = getApiBase()->GetApi(ORT_API_VERSION);
            if (api == nullptr)
            {
                throw CannotLoadModel("'{}' does not provide the ONNX Runtime API version {}", library, ORT_API_VERSION);
            }
            Ort::InitApi(api);
            NES_INFO("Loaded ONNX Runtime {} from {}", getApiBase()->GetVersionString(), library);
        });
}

/// The few functions of the CUDA runtime that the asynchronous inferences need (streams, events, copies, pinned memory), loaded with
/// dlopen like ONNX Runtime (NES_CUDART_LIBRARY, default libcudart.so.12, which ONNX Runtime's CUDA provider loads as well).
struct CudaRuntime
{
    static constexpr int SUCCESS = 0;
    static constexpr int NOT_READY = 600;
    static constexpr unsigned STREAM_NON_BLOCKING = 1;
    static constexpr unsigned EVENT_DISABLE_TIMING = 2;
    static constexpr int STREAM_CAPTURE_MODE_THREAD_LOCAL = 1;
    static constexpr int MEMCPY_HOST_TO_DEVICE = 1;
    static constexpr int MEMCPY_DEVICE_TO_HOST = 2;

    int (*setDevice)(int) = nullptr;
    int (*streamCreateWithFlags)(void**, unsigned) = nullptr;
    int (*streamDestroy)(void*) = nullptr;
    int (*eventCreateWithFlags)(void**, unsigned) = nullptr;
    int (*eventDestroy)(void*) = nullptr;
    int (*eventRecord)(void*, void*) = nullptr;
    int (*eventQuery)(void*) = nullptr;
    int (*memcpyAsync)(void*, const void*, size_t, int, void*) = nullptr;
    int (*mallocHost)(void**, size_t) = nullptr;
    int (*freeHost)(void*) = nullptr;
    int (*malloc)(void**, size_t) = nullptr;
    int (*free)(void*) = nullptr;
    int (*streamSynchronize)(void*) = nullptr;
    int (*threadExchangeStreamCaptureMode)(int*) = nullptr;
    const char* (*getErrorString)(int) = nullptr;

    static const CudaRuntime& get()
    {
        static const CudaRuntime runtime = []
        {
            const char* configured = std::getenv("NES_CUDART_LIBRARY"); /// NOLINT(concurrency-mt-unsafe)
            const std::string library = configured != nullptr ? configured : "libcudart.so.12";
            void* handle = dlopen(library.c_str(), RTLD_NOW | RTLD_GLOBAL);
            if (handle == nullptr)
            {
                throw CannotLoadModel("Cannot load the CUDA runtime from '{}': {}", library, dlerror()); /// NOLINT(concurrency-mt-unsafe)
            }
            CudaRuntime loaded;
            const auto bind = [&](auto& function, const char* name)
            {
                function = reinterpret_cast<std::remove_reference_t<decltype(function)>>(dlsym(handle, name)); /// NOLINT
                if (function == nullptr)
                {
                    throw CannotLoadModel("'{}' has no {}", library, name);
                }
            };
            bind(loaded.setDevice, "cudaSetDevice");
            bind(loaded.streamCreateWithFlags, "cudaStreamCreateWithFlags");
            bind(loaded.streamDestroy, "cudaStreamDestroy");
            bind(loaded.eventCreateWithFlags, "cudaEventCreateWithFlags");
            bind(loaded.eventDestroy, "cudaEventDestroy");
            bind(loaded.eventRecord, "cudaEventRecord");
            bind(loaded.eventQuery, "cudaEventQuery");
            bind(loaded.memcpyAsync, "cudaMemcpyAsync");
            bind(loaded.mallocHost, "cudaMallocHost");
            bind(loaded.freeHost, "cudaFreeHost");
            bind(loaded.malloc, "cudaMalloc");
            bind(loaded.free, "cudaFree");
            bind(loaded.streamSynchronize, "cudaStreamSynchronize");
            bind(loaded.threadExchangeStreamCaptureMode, "cudaThreadExchangeStreamCaptureMode");
            bind(loaded.getErrorString, "cudaGetErrorString");
            return loaded;
        }();
        return runtime;
    }

    void check(const int error, const char* what) const
    {
        if (error != SUCCESS)
        {
            throw InferenceRuntimeFailure("CUDA {} failed: {}", what, getErrorString(error));
        }
    }

    /// ONNX Runtime captures a graph in CUDA's global capture mode: while one thread captures, a call of any other thread in the
    /// default (global) mode that is not allowed during a capture (e.g. cudaMalloc) fails, and so does the capture ("operation not
    /// permitted when stream is capturing"). A thread in thread-local mode ignores the captures of other threads. Each thread that
    /// uses CUDA graphs switches once.
    void ignoreOtherThreadsCaptures() const
    {
        thread_local bool switched = false;
        if (!switched)
        {
            int mode = STREAM_CAPTURE_MODE_THREAD_LOCAL;
            check(threadExchangeStreamCaptureMode(&mode), "cudaThreadExchangeStreamCaptureMode");
            switched = true;
        }
    }
};

/// Whether GPU models run asynchronously on one inference thread (NES_INFERENCE_ASYNC, default 1): every session gets a CUDA stream of
/// its own, which ONNX Runtime's providers use instead of their default stream.
bool asyncInference()
{
    static const bool enabled = environmentNumber("NES_INFERENCE_ASYNC", 1) != 0;
    return enabled;
}

ONNXTensorElementDataType toOnnxType(const TensorElementType type)
{
    switch (type)
    {
        case TensorElementType::F32:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_FLOAT;
        case TensorElementType::F64:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_DOUBLE;
        case TensorElementType::F16:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_FLOAT16;
        case TensorElementType::BF16:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_BFLOAT16;
        case TensorElementType::I8:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_INT8;
        case TensorElementType::I16:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_INT16;
        case TensorElementType::I32:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_INT32;
        case TensorElementType::I64:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_INT64;
        case TensorElementType::U8:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT8;
        case TensorElementType::U16:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT16;
        case TensorElementType::U32:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT32;
        case TensorElementType::U64:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT64;
        case TensorElementType::BOOLEAN:
            return ONNX_TENSOR_ELEMENT_DATA_TYPE_BOOL;
    }
    std::unreachable();
}

size_t onnxElementSize(const ONNXTensorElementDataType type)
{
    switch (type)
    {
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_BOOL:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_INT8:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT8:
            return 1;
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_FLOAT16:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_BFLOAT16:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_INT16:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT16:
            return 2;
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_FLOAT:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_INT32:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT32:
            return 4;
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_DOUBLE:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_INT64:
        case ONNX_TENSOR_ELEMENT_DATA_TYPE_UINT64:
            return 8;
        default:
            throw InferenceRuntimeFailure("Unsupported ONNX output element type {}", static_cast<int>(type));
    }
}

/// The shape of input `tensor` for `size` bytes of data: its static dimensions, and its one dynamic dimension from the size.
std::vector<int64_t> resolveShape(const TensorSpec& tensor, const size_t size)
{
    const auto element = elementSize(tensor.type);
    if (size % element != 0)
    {
        throw InferenceRuntimeFailure("Model input '{}' got {} B, which is no whole number of {} B elements", tensor.name, size, element);
    }
    const auto elements = static_cast<int64_t>(size / element);
    int64_t staticElements = 1;
    for (const auto dim : tensor.shape)
    {
        if (dim != DynamicDimension)
        {
            staticElements *= dim;
        }
    }
    std::vector<int64_t> shape;
    int64_t total = 1;
    for (const auto dim : tensor.shape)
    {
        const auto extent = dim != DynamicDimension ? dim : (staticElements != 0 ? elements / staticElements : 0);
        shape.push_back(extent);
        total *= extent;
    }
    if (total != elements)
    {
        throw InferenceRuntimeFailure("Model input '{}' got {} elements, which do not fit its shape {}", tensor.name, elements, tensor.toString());
    }
    return shape;
}

struct OnnxCudaSharedModel final : SharedInferenceModel::Impl
{
    OnnxCudaSharedModel(
        const std::filesystem::path& path, std::vector<TensorSpec> tensors, const std::vector<TensorSpec>& outputs, const size_t sessions)
        : Impl(std::move(tensors))
        , path(path)
        , env(ORT_LOGGING_LEVEL_WARNING, "nes-inference")
        , maxSessions(sessions > 0 ? sessions : std::max<size_t>(1, environmentNumber("NES_ONNXRUNTIME_MAX_SESSIONS", 32)))
        , shrinkArena(environmentNumber("NES_ONNXRUNTIME_ARENA_SHRINK", 1) != 0)
        , profiles(useTensorRt() ? tensorRtProfiles(path) : std::vector<std::string>{})
        , fp16(useTensorRt() && tensorRtFp16(path))
        , cudaGraph(tensorRtCudaGraph())
    {
        /// One session to check and match the tensors; it becomes the first session of the pool.
        pool.push_back(createPooled(0, {}, false));
        const auto& session = pool.front()->session;

        const Ort::AllocatorWithDefaultOptions allocator;
        std::vector<std::string> modelInputs;
        for (size_t index = 0; index < session.GetInputCount(); ++index)
        {
            modelInputs.emplace_back(session.GetInputNameAllocated(index, allocator).get());
        }
        if (modelInputs.size() != inputs.size())
        {
            throw CannotLoadModel("ONNX model '{}' has {} inputs, the registered model {}", path.string(), modelInputs.size(), inputs.size());
        }
        /// The registered model describes its inputs as OpenVINO imported them; their names match the ONNX names, or else their order.
        for (size_t index = 0; index < inputs.size(); ++index)
        {
            const auto found = std::ranges::find(modelInputs, inputs[index].name);
            inputNames.push_back(found != modelInputs.end() ? *found : modelInputs[index]);
        }
        std::vector<std::string> modelOutputs;
        for (size_t index = 0; index < session.GetOutputCount(); ++index)
        {
            modelOutputs.emplace_back(session.GetOutputNameAllocated(index, allocator).get());
        }
        if (modelOutputs.size() != outputs.size())
        {
            throw CannotLoadModel("ONNX model '{}' has {} outputs, the registered model {}", path.string(), modelOutputs.size(), outputs.size());
        }
        /// The outputs in the order of the registered model, matched by name as the inputs.
        for (size_t index = 0; index < outputs.size(); ++index)
        {
            const auto found = std::ranges::find(modelOutputs, outputs[index].name);
            outputNames.push_back(found != modelOutputs.end() ? *found : modelOutputs[index]);
        }
        NES_INFO("Loaded ONNX model {} on the GPU ({})", path.string(), useTensorRt() ? "TensorRT" : "CUDA");
        NES_INFO("ONNX model {} with inputs {} and outputs {}", path.string(), inputNames.size(), outputNames.size());
    }

    [[nodiscard]] std::unique_ptr<RuntimeBackend> createBackend(std::shared_ptr<const SharedInferenceModel> model) const override;

    /// Prototype statistics, printed to stderr when the model is destroyed (NES_ONNXRUNTIME_STATS=1).
    ~OnnxCudaSharedModel() override
    {
        if (environmentNumber("NES_ONNXRUNTIME_STATS", 0) != 0 && runs.load() > 0)
        {
            std::cerr << "[OnnxCuda] " << path.filename().string() << ": runs " << runs.load() << ", sessions " << pool.size()
                      << ", runs with new shapes for their session " << reshapes.load() << ", mean wait for session/lock "
                      << static_cast<double>(waitNs.load()) / runs.load() / 1e6 << " ms, mean Run "
                      << static_cast<double>(runNs.load()) / runs.load() / 1e6 << " ms";
            if (cudaGraph)
            {
                std::cerr << ", CUDA graphs: sessions replaced for a new shape " << graphReplacements.load();
            }
            std::cerr << "\n";
        }
    }
    mutable std::atomic<uint64_t> runs{0};
    mutable std::atomic<uint64_t> reshapes{0};
    mutable std::atomic<uint64_t> waitNs{0};
    mutable std::atomic<uint64_t> runNs{0};
    mutable std::atomic<uint64_t> graphReplacements{0};

    /// With CUDA graphs, an input whose values TensorRT reads on the host (a shape tensor such as det2's hw, INT32 or INT64) stays
    /// in host memory, and its values are part of the session's shapes.
    [[nodiscard]] bool hostInput(const size_t index) const
    {
        return inputs.at(index).type == TensorElementType::I32 || inputs.at(index).type == TensorElementType::I64;
    }

    /// With CUDA graphs: the buffers that a session's graph reads its inputs from and writes its outputs to, bound once; GPU
    /// memory, except for the host inputs.
    struct Graph
    {
        std::vector<int64_t> shapes;
        std::vector<void*> deviceMemory;
        std::vector<std::vector<std::byte>> hostMemory;
        std::vector<Ort::Value> inputs;
        std::vector<Ort::Value> outputs;
        Ort::IoBinding binding{nullptr};
        /// The threads that ran the session. ONNX Runtime's TensorRT provider creates an execution context for each thread at the
        /// thread's first run of the session, which must not be a capture: CUDA does not allow the context's allocations there.
        std::vector<std::thread::id> threads;

        Graph() = default;
        Graph(const Graph&) = delete;
        Graph& operator=(const Graph&) = delete;
        Graph(Graph&&) = delete;
        Graph& operator=(Graph&&) = delete;
        ~Graph()
        {
            /// The values do not own their memory.
            binding = Ort::IoBinding(nullptr);
            inputs.clear();
            outputs.clear();
            for (auto* memory : deviceMemory)
            {
                CudaRuntime::get().free(memory);
            }
        }
    };

    /// A session of the pool. ONNX Runtime plans the convolutions of a session again whenever its input shape differs from the
    /// shape of its previous run (with det2's per-frame sizes, most frames did), so the pool keeps a session per input shape.
    /// A session runs one inference at a time: with several threads on one session, the mapper (whose CropAndResize is an ONNX
    /// Loop) ends in CUDA error 700 (illegal memory access), also in Python with ONNX Runtime 1.22.0 alone.
    struct PooledSession
    {
        Ort::Session session;
        /// The input shapes of its last run.
        std::vector<int64_t> shapes;
        bool inUse = false;
        uint64_t lastUse = 0;
        /// The GPU and, with asynchronous inference or CUDA graphs, the CUDA stream of the session's providers (else nullptr).
        int device = 0;
        void* stream = nullptr;
        /// The session's place in the pool, which picks its GPU.
        size_t index = 0;
        /// With CUDA graphs, after the session's first run.
        std::unique_ptr<Graph> graph;

        PooledSession(Ort::Session session, std::vector<int64_t> shapes, const bool inUse, const int device, void* stream, const size_t index)
            : session(std::move(session)), shapes(std::move(shapes)), inUse(inUse), device(device), stream(stream), index(index)
        {
        }
        PooledSession(const PooledSession&) = delete;
        PooledSession& operator=(const PooledSession&) = delete;
        PooledSession(PooledSession&&) = delete;
        PooledSession& operator=(PooledSession&&) = delete;
        ~PooledSession()
        {
            graph.reset();
            if (stream != nullptr)
            {
                /// The session's providers use the stream until the session is gone.
                session = Ort::Session(nullptr);
                CudaRuntime::get().streamDestroy(stream);
            }
        }
    };

    /// The `index`-th session of the pool with its stream.
    [[nodiscard]] std::unique_ptr<PooledSession> createPooled(const size_t index, std::vector<int64_t> shapes, const bool inUse) const
    {
        const auto& device = gpuDevices()[index % gpuDevices().size()];
        const int deviceNumber = std::stoi(device);
        void* stream = nullptr;
        if (asyncInference() || cudaGraph)
        {
            const auto& cuda = CudaRuntime::get();
            cuda.check(cuda.setDevice(deviceNumber), "cudaSetDevice");
            cuda.check(cuda.streamCreateWithFlags(&stream, CudaRuntime::STREAM_NON_BLOCKING), "cudaStreamCreateWithFlags");
        }
        try
        {
            if (cudaGraph)
            {
                CudaRuntime::get().ignoreOtherThreadsCaptures();
            }
            return std::make_unique<PooledSession>(createSession(index, stream), std::move(shapes), inUse, deviceNumber, stream, index);
        }
        catch (...)
        {
            if (stream != nullptr)
            {
                CudaRuntime::get().streamDestroy(stream);
            }
            throw;
        }
    }

    /// An idle session whose last run had the input shapes `shapes`; else a new session, while the pool has fewer than
    /// maxSessions; else the least recently used idle session, which plans again for the new shapes. Waits while all sessions
    /// are in use.
    PooledSession& acquire(const std::vector<int64_t>& shapes) const { return *acquire(shapes, true); }

    /// acquire, but returns nullptr instead of waiting if `wait` is false and all sessions are in use.
    PooledSession* acquire(const std::vector<int64_t>& shapes, const bool wait) const
    {
        std::unique_lock lock(poolMutex);
        while (true)
        {
            for (const auto& pooled : pool)
            {
                if (!pooled->inUse && pooled->shapes == shapes && !pooled->shapes.empty())
                {
                    pooled->inUse = true;
                    pooled->lastUse = ++uses;
                    return pooled.get();
                }
            }
            if (pool.size() + creating < maxSessions)
            {
                const auto sessionIndex = pool.size() + creating;
                ++creating;
                ++reshapes;
                lock.unlock();
                std::unique_ptr<PooledSession> created;
                try
                {
                    created = createPooled(sessionIndex, shapes, true);
                }
                catch (...)
                {
                    lock.lock();
                    --creating;
                    poolFree.notify_all();
                    throw;
                }
                lock.lock();
                --creating;
                created->lastUse = ++uses;
                pool.push_back(std::move(created));
                return pool.back().get();
            }
            PooledSession* leastRecent = nullptr;
            for (const auto& pooled : pool)
            {
                if (!pooled->inUse && (leastRecent == nullptr || pooled->lastUse < leastRecent->lastUse))
                {
                    leastRecent = pooled.get();
                }
            }
            if (leastRecent != nullptr)
            {
                ++reshapes;
                leastRecent->inUse = true;
                leastRecent->shapes = shapes;
                leastRecent->lastUse = ++uses;
                return leastRecent;
            }
            if (!wait)
            {
                return nullptr;
            }
            poolFree.wait(lock);
        }
    }

    void release(PooledSession& pooled) const
    {
        {
            const std::scoped_lock lock(poolMutex);
            pooled.inUse = false;
        }
        poolFree.notify_one();
    }

    /// The `index`-th session of the pool, on GPU gpuDevices()[index mod n].
    [[nodiscard]] Ort::Session createSession(const size_t index, void* stream) const
    {
        const auto& device = gpuDevices()[index % gpuDevices().size()];
        Ort::SessionOptions options;
        options.SetIntraOpNumThreads(1);
        options.SetGraphOptimizationLevel(GraphOptimizationLevel::ORT_ENABLE_ALL);
        OrtCUDAProviderOptionsV2* cuda = nullptr;
        Ort::ThrowOnError(Ort::GetApi().CreateCUDAProviderOptions(&cuda));
        const std::unique_ptr<OrtCUDAProviderOptionsV2, void (*)(OrtCUDAProviderOptionsV2*)> cudaOwner(
            cuda, [](OrtCUDAProviderOptionsV2* owned) { Ort::GetApi().ReleaseCUDAProviderOptions(owned); });
        /// The input sizes of a model like det2 change from frame to frame. The default (EXHAUSTIVE) benchmarks the convolution
        /// algorithms again for each new size. The memory pool grows by the requested size, not by doubling (the default), which
        /// ran out of the 40 GB of an A100 with det2's large frames.
        const std::vector<const char*> keys{"device_id", "cudnn_conv_algo_search", "arena_extend_strategy"};
        const std::vector<const char*> values{device.c_str(), "HEURISTIC", "kSameAsRequested"};
        Ort::ThrowOnError(Ort::GetApi().UpdateCUDAProviderOptions(cuda, keys.data(), values.data(), keys.size()));
        if (stream != nullptr)
        {
            Ort::ThrowOnError(Ort::GetApi().UpdateCUDAProviderOptionsWithValue(cuda, "user_compute_stream", stream));
        }
        if (useTensorRt())
        {
            OrtTensorRTProviderOptionsV2* tensorRt = nullptr;
            Ort::ThrowOnError(Ort::GetApi().CreateTensorRTProviderOptions(&tensorRt));
            const std::unique_ptr<OrtTensorRTProviderOptionsV2, void (*)(OrtTensorRTProviderOptionsV2*)> tensorRtOwner(
                tensorRt, [](OrtTensorRTProviderOptionsV2* owned) { Ort::GetApi().ReleaseTensorRTProviderOptions(owned); });
            const auto cache = tensorRtCache();
            std::filesystem::create_directories(cache);
            const auto* const halfPrecision = fp16 ? "1" : "0";
            const auto workspace = std::to_string(size_t{8} << 30U);
            std::vector<const char*> trtKeys{
                "device_id",
                "trt_engine_cache_enable",
                "trt_engine_cache_path",
                "trt_timing_cache_enable",
                "trt_timing_cache_path",
                "trt_fp16_enable",
                "trt_max_workspace_size"};
            std::vector<const char*> trtValues{device.c_str(), "1", cache.c_str(), "1", cache.c_str(), halfPrecision, workspace.c_str()};
            if (!profiles.empty())
            {
                trtKeys.insert(trtKeys.end(), {"trt_profile_min_shapes", "trt_profile_opt_shapes", "trt_profile_max_shapes"});
                trtValues.insert(trtValues.end(), {profiles[0].c_str(), profiles[1].c_str(), profiles[2].c_str()});
            }
            if (cudaGraph)
            {
                trtKeys.push_back("trt_cuda_graph_enable");
                trtValues.push_back("1");
            }
            Ort::ThrowOnError(Ort::GetApi().UpdateTensorRTProviderOptions(tensorRt, trtKeys.data(), trtValues.data(), trtKeys.size()));
            if (stream != nullptr)
            {
                Ort::ThrowOnError(Ort::GetApi().UpdateTensorRTProviderOptionsWithValue(tensorRt, "user_compute_stream", stream));
            }
            options.AppendExecutionProvider_TensorRT_V2(*tensorRt);
        }
        options.AppendExecutionProvider_CUDA_V2(*cuda);
        return Ort::Session(env, path.c_str(), options);
    }

    std::filesystem::path path;
    Ort::Env env;
    std::vector<std::string> inputNames;
    std::vector<std::string> outputNames;
    /// Most sessions of the pool (the model's SESSIONS, else NES_ONNXRUNTIME_MAX_SESSIONS, else 32). An idle session holds its weights (about 125 MiB
    /// for det2) and, without shrinking, the GPU memory of its last run.
    size_t maxSessions;
    /// Whether a run returns the unused memory of its session's GPU pool (NES_ONNXRUNTIME_ARENA_SHRINK, default 1). With input
    /// sizes that change per frame, the pool of a session fragments and grows otherwise; a session that keeps one size does not.
    bool shrinkArena;
    /// TensorRT's optimization profile (min, opt, max), if the model has one.
    std::vector<std::string> profiles;
    bool fp16;
    /// Whether the TensorRT sessions replay CUDA graphs (tensorRtCudaGraph).
    bool cudaGraph;

    mutable std::mutex poolMutex;
    mutable std::condition_variable poolFree;
    /// unique_ptr, so that a session stays in place while the vector grows.
    mutable std::vector<std::unique_ptr<PooledSession>> pool;
    mutable size_t creating = 0;
    mutable uint64_t uses = 0;
};

/// One concurrent inference of a model, on a session of the model's pool that last ran the same input shapes. The inputs are the
/// caller's host memory (not copied); ONNX Runtime copies them to the GPU and returns the outputs in host memory.
class OnnxCudaRuntimeBackend final : public RuntimeBackend
{
public:
    explicit OnnxCudaRuntimeBackend(std::shared_ptr<const SharedInferenceModel> owner)
        : owner(std::move(owner))
        , model(dynamic_cast<const OnnxCudaSharedModel&>(this->owner->implementation()))
        , memory(Ort::MemoryInfo::CreateCpu(OrtArenaAllocator, OrtMemTypeDefault))
    {
        /// A captured graph keeps using the memory of its capture: no shrinking with CUDA graphs.
        if (model.shrinkArena && !model.cudaGraph)
        {
            runOptions.AddConfigEntry("memory.enable_memory_arena_shrinkage", "gpu:0");
        }
        /// ONNX Runtime captures a graph at a session's first run, unless the run's graph id is -1.
        skipCapture.AddConfigEntry("gpu_graph_id", "-1");
        inputValues.resize(model.inputs.size());
        inputShapes.resize(model.inputs.size());
        inputNames = model.inputNames | std::views::transform([](const std::string& name) { return name.c_str(); }) | std::ranges::to<std::vector>();
        outputNames = model.outputNames | std::views::transform([](const std::string& name) { return name.c_str(); }) | std::ranges::to<std::vector>();
    }

    void setup(const CompiledModel&) override { throw NotImplemented("An ONNX Runtime backend is set up from a shared model"); }

    void setInput(const size_t index, const std::byte* data, const size_t size) override
    {
        const auto& tensor = model.inputs.at(index);
        const auto shape = resolveShape(tensor, size);
        inputShapes.at(index) = shape;
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast) ONNX Runtime takes a mutable pointer and does not write to inputs
        inputValues.at(index) = Ort::Value::CreateTensor(
            memory, const_cast<std::byte*>(data), size, shape.data(), shape.size(), toOnnxType(tensor.type));
    }

    void infer() override
    {
        /// The input shapes as one key: the extents of each input, and -1 after each input.
        std::vector<int64_t> shapes;
        for (const auto& shape : inputShapes)
        {
            shapes.insert(shapes.end(), shape.begin(), shape.end());
            shapes.push_back(-1);
        }
        if (model.cudaGraph)
        {
            /// A graph replays the shapes it captured, which a shape tensor's values determine.
            for (size_t index = 0; index < inputValues.size(); ++index)
            {
                if (model.hostInput(index))
                {
                    const auto info = inputValues[index].GetTensorTypeAndShapeInfo();
                    for (size_t element = 0; element < info.GetElementCount(); ++element)
                    {
                        shapes.push_back(info.GetElementType() == ONNX_TENSOR_ELEMENT_DATA_TYPE_INT32
                                             ? inputValues[index].GetTensorData<int32_t>()[element]
                                             : inputValues[index].GetTensorData<int64_t>()[element]);
                    }
                    shapes.push_back(-2);
                }
            }
        }
        const auto waitStart = std::chrono::steady_clock::now();
        auto& pooled = model.acquire(shapes);
        try
        {
            std::unique_lock<std::mutex> serialized;
            if (serializeRuns())
            {
                serialized = std::unique_lock(serializeMutex());
            }
            const auto runStart = std::chrono::steady_clock::now();
            if (model.cudaGraph)
            {
                runGraph(pooled, shapes);
            }
            else
            {
                outputs = pooled.session.Run(
                    runOptions, inputNames.data(), inputValues.data(), inputValues.size(), outputNames.data(), outputNames.size());
            }
            const auto runEnd = std::chrono::steady_clock::now();
            ++model.runs;
            model.waitNs += std::chrono::duration_cast<std::chrono::nanoseconds>(runStart - waitStart).count();
            model.runNs += std::chrono::duration_cast<std::chrono::nanoseconds>(runEnd - runStart).count();
        }
        catch (...)
        {
            model.release(pooled);
            throw;
        }
        model.release(pooled);
    }

    [[nodiscard]] std::span<const std::byte> getOutput(const size_t index) override
    {
        if (model.cudaGraph)
        {
            return hostOutputs.at(index);
        }
        const auto& output = outputs.at(index);
        const auto info = output.GetTensorTypeAndShapeInfo();
        const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
        return {static_cast<const std::byte*>(output.GetTensorRawData()), bytes};
    }

private:
    /// A run with CUDA graphs. The session's first run does not capture (graph id -1) and gives the shapes of the outputs, for which
    /// it allocates the GPU buffers that the graph writes to. ONNX Runtime captures the graph at the next run, with these buffers
    /// bound; a thread's first run of the session does not capture either (Graph::threads). Later runs copy the inputs into the graph's buffers on the session's stream, replay the graph, and copy the outputs back.
    void runGraph(OnnxCudaSharedModel::PooledSession& pooled, const std::vector<int64_t>& shapes)
    {
        const auto& cuda = CudaRuntime::get();
        cuda.ignoreOtherThreadsCaptures();
        cuda.check(cuda.setDevice(pooled.device), "cudaSetDevice");
        if (pooled.graph && pooled.graph->shapes != shapes)
        {
            /// The pool gave this session to new shapes: ONNX Runtime cannot capture a second graph in it correctly, so it needs a
            /// new session.
            pooled.graph.reset();
            pooled.session = Ort::Session(nullptr);
            pooled.session = model.createSession(pooled.index, pooled.stream);
            ++model.graphReplacements;
        }
        hostOutputs.resize(model.outputNames.size());
        if (!pooled.graph)
        {
            auto regular = pooled.session.Run(
                skipCapture, inputNames.data(), inputValues.data(), inputValues.size(), outputNames.data(), outputNames.size());
            auto graph = std::make_unique<OnnxCudaSharedModel::Graph>();
            graph->shapes = shapes;
            graph->binding = Ort::IoBinding(pooled.session);
            const Ort::MemoryInfo gpuMemory("Cuda", OrtDeviceAllocator, pooled.device, OrtMemTypeDefault);
            const auto hostMemory = Ort::MemoryInfo::CreateCpu(OrtDeviceAllocator, OrtMemTypeDefault);
            const auto allocate = [&](const size_t bytes)
            {
                void* memory = nullptr;
                cuda.check(cuda.malloc(&memory, std::max<size_t>(bytes, 1)), "cudaMalloc");
                graph->deviceMemory.push_back(memory);
                return memory;
            };
            graph->hostMemory.reserve(inputValues.size());
            for (size_t index = 0; index < inputValues.size(); ++index)
            {
                const auto info = inputValues[index].GetTensorTypeAndShapeInfo();
                const auto shape = info.GetShape();
                const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
                if (model.hostInput(index))
                {
                    const auto* data = static_cast<const std::byte*>(inputValues[index].GetTensorRawData());
                    auto& copy = graph->hostMemory.emplace_back(data, data + bytes);
                    graph->inputs.push_back(Ort::Value::CreateTensor(hostMemory, copy.data(), bytes, shape.data(), shape.size(), info.GetElementType()));
                }
                else
                {
                    graph->inputs.push_back(
                        Ort::Value::CreateTensor(gpuMemory, allocate(bytes), bytes, shape.data(), shape.size(), info.GetElementType()));
                }
                graph->binding.BindInput(inputNames[index], graph->inputs.back());
            }
            for (size_t index = 0; index < regular.size(); ++index)
            {
                const auto info = regular[index].GetTensorTypeAndShapeInfo();
                const auto shape = info.GetShape();
                const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
                graph->outputs.push_back(
                    Ort::Value::CreateTensor(gpuMemory, allocate(bytes), bytes, shape.data(), shape.size(), info.GetElementType()));
                graph->binding.BindOutput(outputNames[index], graph->outputs.back());
                const auto* data = static_cast<const std::byte*>(regular[index].GetTensorRawData());
                hostOutputs[index].assign(data, data + bytes);
            }
            graph->threads.push_back(std::this_thread::get_id());
            pooled.graph = std::move(graph);
            return;
        }
        auto& graph = *pooled.graph;
        for (size_t index = 0; index < inputValues.size(); ++index)
        {
            if (!model.hostInput(index))
            {
                const auto info = inputValues[index].GetTensorTypeAndShapeInfo();
                const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
                cuda.check(cuda.memcpyAsync(graph.inputs[index].GetTensorMutableRawData(), inputValues[index].GetTensorRawData(), bytes,
                    CudaRuntime::MEMCPY_HOST_TO_DEVICE, pooled.stream), "cudaMemcpyAsync");
            }
        }
        if (std::ranges::contains(graph.threads, std::this_thread::get_id()))
        {
            pooled.session.Run(runOptions, graph.binding);
        }
        else
        {
            pooled.session.Run(skipCapture, graph.binding);
            graph.threads.push_back(std::this_thread::get_id());
        }
        for (size_t index = 0; index < graph.outputs.size(); ++index)
        {
            const auto info = graph.outputs[index].GetTensorTypeAndShapeInfo();
            const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
            hostOutputs[index].resize(bytes);
            if (bytes > 0)
            {
                cuda.check(cuda.memcpyAsync(hostOutputs[index].data(), graph.outputs[index].GetTensorRawData(), bytes,
                    CudaRuntime::MEMCPY_DEVICE_TO_HOST, pooled.stream), "cudaMemcpyAsync");
            }
        }
        cuda.check(cuda.streamSynchronize(pooled.stream), "cudaStreamSynchronize");
    }

    std::shared_ptr<const SharedInferenceModel> owner;
    const OnnxCudaSharedModel& model;
    Ort::MemoryInfo memory;
    Ort::RunOptions runOptions;
    Ort::RunOptions skipCapture;
    /// With CUDA graphs: the outputs of the last run, copied from the GPU.
    std::vector<std::vector<std::byte>> hostOutputs;
    std::vector<Ort::Value> inputValues;
    std::vector<std::vector<int64_t>> inputShapes;
    std::vector<const char*> inputNames;
    std::vector<const char*> outputNames;
    std::vector<Ort::Value> outputs;
};

/// Asynchronous inferences on the sessions of a model's pool (see AsyncInference). A call binds the inputs (host memory, which
/// ONNX Runtime copies to the GPU during Run) and the outputs (GPU memory that ONNX Runtime allocates), runs with
/// disable_synchronize_execution_providers so that Run returns once the work is enqueued on the session's stream, enqueues the
/// copies of the outputs to pinned host memory, and records an event after them. The session and the outputs stay with the call
/// until finish.
class OnnxCudaAsyncInference final : public AsyncInference
{
public:
    OnnxCudaAsyncInference(std::shared_ptr<const SharedInferenceModel> owner, const size_t calls)
        : owner(std::move(owner))
        , model(dynamic_cast<const OnnxCudaSharedModel&>(this->owner->implementation()))
        , cpuMemory(Ort::MemoryInfo::CreateCpu(OrtArenaAllocator, OrtMemTypeDefault))
        , slots(calls)
    {
        runOptions.AddConfigEntry("disable_synchronize_execution_providers", "1");
        inputNames = model.inputNames | std::views::transform([](const std::string& name) { return name.c_str(); }) | std::ranges::to<std::vector>();
        outputNames = model.outputNames | std::views::transform([](const std::string& name) { return name.c_str(); }) | std::ranges::to<std::vector>();
    }

    ~OnnxCudaAsyncInference() override
    {
        const auto& cuda = CudaRuntime::get();
        for (size_t call = 0; call < slots.size(); ++call)
        {
            auto& slot = slots[call];
            if (slot.busy)
            {
                /// The GPU may still write into the outputs and the pinned buffers: wait for the call.
                while (cuda.eventQuery(slot.event) == CudaRuntime::NOT_READY)
                {
                    std::this_thread::yield();
                }
                finish(call);
            }
            for (auto& host : slot.hostOutputs)
            {
                if (host.data != nullptr)
                {
                    cuda.freeHost(host.data);
                }
            }
            if (slot.event != nullptr)
            {
                cuda.eventDestroy(slot.event);
            }
        }
    }

    std::optional<size_t> trySubmit(const std::span<const std::span<const std::byte>> inputs) override
    {
        const auto free = std::ranges::find_if(slots, [](const Slot& slot) { return !slot.busy; });
        if (free == slots.end())
        {
            return std::nullopt;
        }
        std::vector<int64_t> shapes;
        std::vector<std::vector<int64_t>> inputShapes;
        for (size_t index = 0; index < inputs.size(); ++index)
        {
            inputShapes.push_back(resolveShape(model.inputs.at(index), inputs[index].size()));
            shapes.insert(shapes.end(), inputShapes.back().begin(), inputShapes.back().end());
            shapes.push_back(-1);
        }
        auto* const pooled = model.acquire(shapes, false);
        if (pooled == nullptr)
        {
            return std::nullopt;
        }
        auto& slot = *free;
        const auto& cuda = CudaRuntime::get();
        try
        {
            const auto runStart = std::chrono::steady_clock::now();
            cuda.check(cuda.setDevice(pooled->device), "cudaSetDevice");
            Ort::IoBinding binding(pooled->session);
            std::vector<Ort::Value> inputValues;
            for (size_t index = 0; index < inputs.size(); ++index)
            {
                const auto& shape = inputShapes[index];
                /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast) ONNX Runtime takes a mutable pointer and does not write to inputs
                inputValues.push_back(Ort::Value::CreateTensor(cpuMemory, const_cast<std::byte*>(inputs[index].data()), inputs[index].size(),
                    shape.data(), shape.size(), toOnnxType(model.inputs[index].type)));
                binding.BindInput(inputNames[index], inputValues.back());
            }
            const Ort::MemoryInfo gpuMemory("Cuda", OrtDeviceAllocator, pooled->device, OrtMemTypeDefault);
            for (const auto* name : outputNames)
            {
                binding.BindOutput(name, gpuMemory);
            }
            pooled->session.Run(runOptions, binding);
            slot.deviceOutputs = binding.GetOutputValues();
            slot.hostOutputs.resize(slot.deviceOutputs.size());
            slot.sizes.resize(slot.deviceOutputs.size());
            for (size_t index = 0; index < slot.deviceOutputs.size(); ++index)
            {
                const auto info = slot.deviceOutputs[index].GetTensorTypeAndShapeInfo();
                const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
                auto& host = slot.hostOutputs[index];
                if (host.capacity < bytes)
                {
                    if (host.data != nullptr)
                    {
                        cuda.freeHost(host.data);
                        host.data = nullptr;
                        host.capacity = 0;
                    }
                    cuda.check(cuda.mallocHost(&host.data, bytes), "cudaMallocHost");
                    host.capacity = bytes;
                }
                slot.sizes[index] = bytes;
                if (bytes > 0)
                {
                    cuda.check(cuda.memcpyAsync(host.data, slot.deviceOutputs[index].GetTensorRawData(), bytes,
                        CudaRuntime::MEMCPY_DEVICE_TO_HOST, pooled->stream), "cudaMemcpyAsync");
                }
            }
            if (slot.event == nullptr || slot.eventDevice != pooled->device)
            {
                if (slot.event != nullptr)
                {
                    cuda.eventDestroy(slot.event);
                }
                cuda.check(cuda.eventCreateWithFlags(&slot.event, CudaRuntime::EVENT_DISABLE_TIMING), "cudaEventCreateWithFlags");
                slot.eventDevice = pooled->device;
            }
            cuda.check(cuda.eventRecord(slot.event, pooled->stream), "cudaEventRecord");
            ++model.runs;
            model.runNs += std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - runStart).count();
        }
        catch (...)
        {
            slot.deviceOutputs.clear();
            model.release(*pooled);
            throw;
        }
        slot.pooled = pooled;
        slot.busy = true;
        return static_cast<size_t>(free - slots.begin());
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
        const auto& slot = slots.at(call);
        return {static_cast<const std::byte*>(slot.hostOutputs.at(index).data), slot.sizes.at(index)};
    }

    void finish(const size_t call) override
    {
        auto& slot = slots.at(call);
        slot.deviceOutputs.clear();
        if (slot.pooled != nullptr)
        {
            model.release(*slot.pooled);
            slot.pooled = nullptr;
        }
        slot.busy = false;
    }

private:
    struct HostBuffer
    {
        void* data = nullptr;
        size_t capacity = 0;
    };

    struct Slot
    {
        bool busy = false;
        OnnxCudaSharedModel::PooledSession* pooled = nullptr;
        std::vector<Ort::Value> deviceOutputs;
        std::vector<HostBuffer> hostOutputs;
        std::vector<size_t> sizes;
        void* event = nullptr;
        int eventDevice = -1;
    };

    std::shared_ptr<const SharedInferenceModel> owner;
    const OnnxCudaSharedModel& model;
    Ort::MemoryInfo cpuMemory;
    Ort::RunOptions runOptions;
    std::vector<const char*> inputNames;
    std::vector<const char*> outputNames;
    std::vector<Slot> slots;
};

std::unique_ptr<RuntimeBackend> OnnxCudaSharedModel::createBackend(std::shared_ptr<const SharedInferenceModel> model) const
{
    return std::make_unique<OnnxCudaRuntimeBackend>(std::move(model));
}

}

std::unique_ptr<AsyncInference> AsyncInference::createOnnxCuda(std::shared_ptr<const SharedInferenceModel> model, const size_t calls)
{
    /// A CUDA graph replay waits for the GPU in Run, so models with graphs run on several threads instead.
    if (!asyncInference() || dynamic_cast<const OnnxCudaSharedModel&>(model->implementation()).cudaGraph)
    {
        return nullptr;
    }
    return std::make_unique<OnnxCudaAsyncInference>(std::move(model), calls);
}

std::shared_ptr<const SharedInferenceModel>
SharedInferenceModel::compileOnnxCuda(const std::filesystem::path& onnxModel, const CompiledModel& model, const size_t sessions)
{
    loadOnnxRuntime();
    try
    {
        return std::make_shared<const SharedInferenceModel>(std::make_unique<OnnxCudaSharedModel>(onnxModel, model.getInputs(), model.getOutputs(), sessions));
    }
    catch (const Ort::Exception& exception)
    {
        throw CannotLoadModel("ONNX Runtime cannot load '{}' on the GPU: {}", onnxModel.string(), exception.what());
    }
}

}
