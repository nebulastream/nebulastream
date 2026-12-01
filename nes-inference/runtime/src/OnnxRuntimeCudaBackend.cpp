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
    {
        /// One session to check and match the tensors; it becomes the first session of the pool.
        pool.push_back(std::make_unique<PooledSession>(PooledSession{.session = createSession(0), .shapes = {}, .inUse = false, .lastUse = 0}));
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
                      << static_cast<double>(runNs.load()) / runs.load() / 1e6 << " ms\n";
        }
    }
    mutable std::atomic<uint64_t> runs{0};
    mutable std::atomic<uint64_t> reshapes{0};
    mutable std::atomic<uint64_t> waitNs{0};
    mutable std::atomic<uint64_t> runNs{0};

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
    };

    /// An idle session whose last run had the input shapes `shapes`; else a new session, while the pool has fewer than
    /// maxSessions; else the least recently used idle session, which plans again for the new shapes. Waits while all sessions
    /// are in use.
    PooledSession& acquire(const std::vector<int64_t>& shapes) const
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
                    return *pooled;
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
                    created = std::make_unique<PooledSession>(PooledSession{.session = createSession(sessionIndex), .shapes = shapes, .inUse = true, .lastUse = 0});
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
                return *pool.back();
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
                return *leastRecent;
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
    [[nodiscard]] Ort::Session createSession(const size_t index) const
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
            Ort::ThrowOnError(Ort::GetApi().UpdateTensorRTProviderOptions(tensorRt, trtKeys.data(), trtValues.data(), trtKeys.size()));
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
        if (model.shrinkArena)
        {
            runOptions.AddConfigEntry("memory.enable_memory_arena_shrinkage", "gpu:0");
        }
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
            outputs = pooled.session.Run(
                runOptions, inputNames.data(), inputValues.data(), inputValues.size(), outputNames.data(), outputNames.size());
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
        const auto& output = outputs.at(index);
        const auto info = output.GetTensorTypeAndShapeInfo();
        const auto bytes = info.GetElementCount() * onnxElementSize(info.GetElementType());
        return {static_cast<const std::byte*>(output.GetTensorRawData()), bytes};
    }

private:
    std::shared_ptr<const SharedInferenceModel> owner;
    const OnnxCudaSharedModel& model;
    Ort::MemoryInfo memory;
    Ort::RunOptions runOptions;
    std::vector<Ort::Value> inputValues;
    std::vector<std::vector<int64_t>> inputShapes;
    std::vector<const char*> inputNames;
    std::vector<const char*> outputNames;
    std::vector<Ort::Value> outputs;
};

std::unique_ptr<RuntimeBackend> OnnxCudaSharedModel::createBackend(std::shared_ptr<const SharedInferenceModel> model) const
{
    return std::make_unique<OnnxCudaRuntimeBackend>(std::move(model));
}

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
