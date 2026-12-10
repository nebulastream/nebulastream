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

#include "TensorRtEngine.hpp"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <ios>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <dlfcn.h>
#include <unistd.h>

#include <NvInfer.h>
#include <NvOnnxParser.h>
#include <fmt/format.h>
#include <fmt/ranges.h>

#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <ModelCache.hpp>
#include "CudaRuntime.hpp"
#include "GpuLibraries.hpp"

namespace NES
{

namespace
{
/// The most GPU memory for the intermediate results of one layer. TensorRT does not use faster kernels that need more.
constexpr size_t WORKSPACE_BYTES = size_t{8} << 30U;

class Logger final : public nvinfer1::ILogger
{
    void log(const Severity severity, const char* message) noexcept override
    {
        if (severity <= Severity::kERROR)
        {
            NES_ERROR("TensorRT: {}", message);
        }
        else if (severity == Severity::kWARNING)
        {
            NES_WARNING("TensorRT: {}", message);
        }
    }
};

Logger& logger()
{
    static Logger instance;
    return instance;
}

/// The function `name` of a library, see openGpuLibrary. The library stays loaded.
template <typename Function>
Function* loadFunction(const char* library, const char* name)
{
    void* handle = Gpu::openGpuLibrary(library);
    if (handle == nullptr)
    {
        throw CannotLoadModel("Cannot load '{}': {}", library, dlerror()); /// NOLINT(concurrency-mt-unsafe)
    }
    auto* const function = reinterpret_cast<Function*>(dlsym(handle, name)); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (function == nullptr)
    {
        throw CannotLoadModel("'{}' has no {}", library, name);
    }
    return function;
}

constexpr auto* TENSORRT_LIBRARY = "libnvinfer.so.10";
constexpr auto* ONNX_PARSER_LIBRARY = "libnvonnxparser.so.10";

/// The name of the first GPU, on which the engine is built.
std::string gpuName()
{
    constexpr auto* driver = "libcuda.so.1";
    std::array<char, 256> name{};
    int device = 0;
    if (loadFunction<int(unsigned)>(driver, "cuInit")(0) != 0 || loadFunction<int(int*, int)>(driver, "cuDeviceGet")(&device, 0) != 0
        || loadFunction<int(char*, int, int)>(driver, "cuDeviceGetName")(name.data(), static_cast<int>(name.size()) - 1, device) != 0)
    {
        throw CannotLoadModel("No GPU to build a TensorRT engine on");
    }
    return name.data();
}

std::vector<char> readFile(const std::filesystem::path& path)
{
    std::ifstream file(path, std::ios::binary);
    std::vector<char> content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    if (content.empty())
    {
        throw CannotLoadModel("Cannot read the TensorRT engine {}", path);
    }
    return content;
}

/// Writes the file under another name and renames it, so that a concurrent or interrupted store leaves no half file. A failure only
/// costs the next build.
void storeFile(const std::filesystem::path& path, const std::vector<char>& content)
{
    std::error_code error;
    std::filesystem::create_directories(path.parent_path(), error);
    const std::filesystem::path staging = fmt::format("{}.tmp-{}", path.string(), ::getpid());
    {
        std::ofstream file(staging, std::ios::binary);
        file.write(content.data(), static_cast<std::streamsize>(content.size()));
        if (!file.good())
        {
            error = std::make_error_code(std::errc::io_error);
        }
    }
    if (!error)
    {
        std::filesystem::rename(staging, path, error);
    }
    if (error)
    {
        NES_WARNING("Could not store the TensorRT engine {}: {}", path, error.message());
        std::filesystem::remove(staging, error);
    }
}

nvinfer1::Dims toDims(const std::vector<int64_t>& shape)
{
    nvinfer1::Dims dims{};
    if (shape.size() > nvinfer1::Dims::MAX_DIMS)
    {
        throw CannotLoadModel("TensorRT supports no shape with {} dimensions", shape.size());
    }
    dims.nbDims = static_cast<int32_t>(shape.size());
    std::ranges::copy(shape, std::begin(dims.d));
    return dims;
}

std::vector<char> build(const std::filesystem::path& model, const std::vector<TensorSpec>& inputs, const TensorRtOptions& options)
{
    const auto& cuda = Gpu::CudaRuntime::get();
    cuda.check(cuda.setDevice(0), "cudaSetDevice");
    const std::unique_ptr<nvinfer1::IBuilder> builder(
        static_cast<nvinfer1::IBuilder*>(
            loadFunction<void*(void*, int32_t)>(TENSORRT_LIBRARY, "createInferBuilder_INTERNAL")(&logger(), NV_TENSORRT_VERSION)));
    if (!builder)
    {
        throw CannotLoadModel("TensorRT cannot create a builder of version {}", NV_TENSORRT_VERSION);
    }
    const std::unique_ptr<nvinfer1::INetworkDefinition> network(builder->createNetworkV2(0));
    /// The parser owns the weights, which the builder reads.
    const std::unique_ptr<nvonnxparser::IParser> parser(
        static_cast<nvonnxparser::IParser*>(loadFunction<void*(void*, void*, int)>(ONNX_PARSER_LIBRARY, "createNvOnnxParser_INTERNAL")(
            network.get(), &logger(), NV_ONNX_PARSER_VERSION)));
    if (!network || !parser)
    {
        throw CannotLoadModel("TensorRT cannot create a parser for ONNX models");
    }
    if (!parser->parseFromFile(std::filesystem::canonical(model).c_str(), static_cast<int>(nvinfer1::ILogger::Severity::kWARNING)))
    {
        std::vector<std::string> errors;
        for (int index = 0; index < parser->getNbErrors(); ++index)
        {
            errors.emplace_back(parser->getError(index)->desc());
        }
        throw CannotLoadModel("TensorRT cannot read the model {}: {}", model, fmt::join(errors, "; "));
    }
    const std::unique_ptr<nvinfer1::IBuilderConfig> config(builder->createBuilderConfig());
    config->setMemoryPoolLimit(nvinfer1::MemoryPoolType::kWORKSPACE, WORKSPACE_BYTES);
    if (options.fp16)
    {
        config->setFlag(nvinfer1::BuilderFlag::kFP16);
    }

    /// A shape for each input that the network leaves open: the range of the options, or the fixed shape that NES gives the input (a
    /// dynamic batch is always 1).
    auto* const profile = builder->createOptimizationProfile(); /// owned by the builder
    bool hasDynamicInputs = false;
    for (int32_t index = 0; index < network->getNbInputs(); ++index)
    {
        const std::string name = network->getInput(index)->getName();
        const auto dims = network->getInput(index)->getDimensions();
        if (std::ranges::none_of(dims.d, dims.d + dims.nbDims, [](const int64_t extent) { return extent < 0; }))
        {
            continue;
        }
        hasDynamicInputs = true;
        const auto range = std::ranges::find(options.shapes, name, &ShapeRange::tensor);
        const auto input = std::ranges::find(inputs, name, &TensorSpec::name);
        if (range == options.shapes.end() && (input == inputs.end() || !input->isStatic()))
        {
            throw CannotLoadModel("Input '{}' of the model {} has no range (model option SHAPES)", name, model);
        }
        using enum nvinfer1::OptProfileSelector;
        const bool accepted = range != options.shapes.end() ? profile->setDimensions(name.c_str(), kMIN, toDims(range->smallest))
                && profile->setDimensions(name.c_str(), kOPT, toDims(range->typical))
                && profile->setDimensions(name.c_str(), kMAX, toDims(range->largest))
                                                            : profile->setDimensions(name.c_str(), kMIN, toDims(input->shape))
                && profile->setDimensions(name.c_str(), kOPT, toDims(input->shape))
                && profile->setDimensions(name.c_str(), kMAX, toDims(input->shape));
        if (!accepted)
        {
            throw CannotLoadModel("TensorRT does not accept the shapes of input '{}' of the model {}", name, model);
        }
    }
    if (hasDynamicInputs)
    {
        config->addOptimizationProfile(profile);
    }

    const std::unique_ptr<nvinfer1::IHostMemory> engine(builder->buildSerializedNetwork(*network, *config));
    if (!engine)
    {
        throw CannotLoadModel("TensorRT cannot build an engine for the model {}", model);
    }
    const auto* const data = static_cast<const char*>(engine->data());
    return {data, data + engine->size()}; /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}
}

nvinfer1::IRuntime& tensorRtRuntime()
{
    static nvinfer1::IRuntime* const runtime = []
    {
        auto* const created = static_cast<nvinfer1::IRuntime*>(
            loadFunction<void*(void*, int32_t)>(TENSORRT_LIBRARY, "createInferRuntime_INTERNAL")(&logger(), NV_TENSORRT_VERSION));
        if (created == nullptr)
        {
            throw CannotLoadModel("'{}' cannot create a runtime of TensorRT version {}", TENSORRT_LIBRARY, NV_TENSORRT_VERSION);
        }
        return created;
    }();
    return *runtime;
}

std::vector<char>
loadTensorRtEngine(const std::filesystem::path& model, const std::vector<TensorSpec>& inputs, const TensorRtOptions& options)
{
    if (model.extension() == ".plan")
    {
        return readFile(model);
    }
    std::string shapes;
    for (const auto& range : options.shapes)
    {
        shapes += fmt::format(
            "{}:{},{},{};", range.tensor, fmt::join(range.smallest, "x"), fmt::join(range.typical, "x"), fmt::join(range.largest, "x"));
    }
    const auto recipe
        = fmt::format("nes-tensorrt-engine-1\n{}\n{}\n{}\n{}\n", NV_TENSORRT_VERSION, gpuName(), options.fp16 ? "FP16" : "FP32", shapes);

    /// Models of several sources are often the same file: the first build serves all.
    static std::mutex mutex;
    const std::scoped_lock lock(mutex);
    const auto directory = modelCacheDirectory("tensorrt-engine");
    const auto key = directory ? modelCacheKey(model, recipe) : std::nullopt;
    const auto entry = key ? std::make_optional(*directory / (*key + ".plan")) : std::nullopt;
    std::error_code error;
    if (entry && std::filesystem::is_regular_file(*entry, error))
    {
        NES_INFO("TensorRT engine of the model {} from the cache {}", model, *entry);
        return readFile(*entry);
    }
    NES_WARNING("Building the TensorRT engine of the model {}. This can take minutes.", model);
    const auto start = std::chrono::steady_clock::now();
    auto engine = build(model, inputs, options);
    NES_WARNING(
        "Built the TensorRT engine of the model {} in {} s",
        model,
        std::chrono::duration_cast<std::chrono::seconds>(std::chrono::steady_clock::now() - start).count());
    if (entry)
    {
        storeFile(*entry, engine);
    }
    return engine;
}

}
