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

#include <OpenVinoRuntimeBackend.hpp>

#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <RuntimeBackend.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ios>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <utility>
#include <vector>
#include <openvino/core/model.hpp>
#include <openvino/core/shape.hpp>
#include <openvino/core/type/element_type.hpp>
#include <openvino/core/type/float16.hpp>
#include <openvino/runtime/core.hpp>
#include <openvino/runtime/properties.hpp>
#include <openvino/runtime/tensor.hpp>

namespace NES
{

namespace
{
/// Property of the patched CPU plugin (ov::intel_cpu::caller_thread_graphs, not in the public headers).
constexpr auto CallerThreadGraphs = "CPU_CALLER_THREAD_GRAPHS";

/// Process-wide OpenVINO runtime: one `ov::Core` and the models read from it, behind one
/// lock. The core, its cache, and the mutex share a single lifetime and are torn down together at process exit.
///
/// `read_model` takes seconds for a large model, and every operator that uses the model needs it, so the parsed model
/// is cached and reused.
///
/// An operator compiles its model once for all its worker threads. `CPU_CALLER_THREAD_GRAPHS` (a NES patch to the CPU
/// plugin, see vcpkg/vcpkg-registry/ports/openvino/caller-thread-graphs.patch) makes the compiled model hold one graph
/// per worker thread. The graphs share the repacked weights, and each infer request keeps the graph it got when it was
/// created and runs on the calling thread, so the worker threads run their inferences in parallel.
class OpenVinoRuntime
{
public:
    static OpenVinoRuntime& instance()
    {
        static OpenVinoRuntime runtime;
        return runtime;
    }

    ov::CompiledModel compile(const CompiledModel& model, size_t workers)
    {
        const std::scoped_lock lock(mutex);
        /// Without pinning disabled, OpenVINO pins every worker thread that runs an inference to the same core.
        /// LATENCY gives the single stream that CPU_CALLER_THREAD_GRAPHS requires.
        return core.compile_model(
            getOrRead(model),
            "CPU",
            ov::hint::execution_mode(ov::hint::ExecutionMode::ACCURACY),
            ov::hint::performance_mode(ov::hint::PerformanceMode::LATENCY),
            ov::hint::enable_cpu_pinning(false),
            std::pair<std::string, ov::Any>{CallerThreadGraphs, static_cast<int32_t>(workers)});
    }

private:
    OpenVinoRuntime() = default;

    std::shared_ptr<ov::Model> getOrRead(const CompiledModel& model)
    {
        /// The payload buffer is ref-counted and shared by every copy of a model, so its address identifies the model.
        /// An entry whose `weak_ptr` locks to the same buffer is a hit, and one whose `weak_ptr` has expired
        /// belongs to a model that has been destroyed.
        const auto* payloadOwner = model.getBackendModel().modelGraph.buffer.get();
        for (auto entry = cache.begin(); entry != cache.end();)
        {
            const auto pinned = entry->payload.lock();
            if (!pinned)
            {
                entry = cache.erase(entry);
                continue;
            }
            if (pinned.get() == payloadOwner)
            {
                return entry->model;
            }
            ++entry;
        }

        const auto& backendModel = model.getBackendModel();
        const auto modelGraphBytes = backendModel.modelGraphView();
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) byte-to-text for OpenVINO XML payload
        const std::string modelXml(reinterpret_cast<const char*>(modelGraphBytes.data()), modelGraphBytes.size());
        const auto modelWeightsBytes = backendModel.modelWeightsView();
        std::vector<std::uint8_t> modelBin(modelWeightsBytes.size());
        std::ranges::transform(modelWeightsBytes, modelBin.begin(), [](std::byte value) { return static_cast<std::uint8_t>(value); });

        const ov::Shape modelInputShape(model.getInputShape().begin(), model.getInputShape().end());
        ov::Tensor weights(ov::element::u8, {modelBin.size()});
        if (!modelBin.empty())
        {
            std::memcpy(weights.data<std::uint8_t>(), modelBin.data(), modelBin.size());
        }

        auto openVinoModel = core.read_model(modelXml, weights);
        openVinoModel->reshape(modelInputShape);

        cache.push_back(CacheEntry{.payload = backendModel.modelGraph.buffer, .model = openVinoModel});
        return openVinoModel;
    }

    struct CacheEntry
    {
        /// NOLINTNEXTLINE(modernize-avoid-c-arrays) mirrors the model payload's array buffer
        std::weak_ptr<const std::byte[]> payload;
        std::shared_ptr<ov::Model> model;
    };

    ov::Core core;
    std::mutex mutex;
    std::vector<CacheEntry> cache;
};
}

std::vector<std::unique_ptr<RuntimeBackend>> OpenVinoRuntimeBackend::createPerWorker(const CompiledModel& model, size_t workers)
{
    PRECONDITION(workers > 0, "An inference operator needs at least one worker thread");
    auto compiledModel = std::make_shared<ov::CompiledModel>(OpenVinoRuntime::instance().compile(model, workers));
    const RuntimeMetadata metadata{
        .inputShape = model.getInputShape(),
        .nDim = model.getNDim(),
        .functionName = model.getFunctionName(),
        .inputSize = model.inputSize(),
        .outputSize = model.outputSize()};

    /// OpenVINO gives each new infer request the graph with the fewest requests, lowest index first, so creating the
    /// requests in worker order binds the request of worker i to graph i.
    std::vector<std::unique_ptr<RuntimeBackend>> backends;
    backends.reserve(workers);
    for (size_t worker = 0; worker < workers; ++worker)
    {
        backends.push_back(std::make_unique<OpenVinoRuntimeBackend>(compiledModel, metadata));
    }
    return backends;
}

OpenVinoRuntimeBackend::OpenVinoRuntimeBackend(std::shared_ptr<ov::CompiledModel> compiledModel, RuntimeMetadata metadata)
    : compiledModel(std::move(compiledModel))
    , inferRequest(this->compiledModel->create_infer_request())
    , metadata(std::move(metadata))
    , inputElementType(this->compiledModel->input(0).get_element_type())
    , inputShape(this->compiledModel->input(0).get_shape())
    , outputElementType(this->compiledModel->output(0).get_element_type())
    , outputShape(this->compiledModel->output(0).get_shape())
    /// When other element types are supported, use inputElementType.size()/outputElementType.size() instead of sizeof(float).
    , requiredInputSize(sizeof(float) * ov::shape_size(inputShape))
    , requiredOutputSize(sizeof(float) * ov::shape_size(outputShape))
{
}

void OpenVinoRuntimeBackend::infer(std::byte* inputBuffer, size_t inputBufferSize, std::byte* outputBuffer, size_t outputBufferSize)
{
    if (inputBufferSize < requiredInputSize)
    {
        throw NES::InferenceRuntimeFailure(
            "Model Execution failed. Buffer capacity {} B is insufficient for model input size {} B", inputBufferSize, requiredInputSize);
    }

    if (outputBufferSize < requiredOutputSize)
    {
        throw NES::InferenceRuntimeFailure(
            "Model Execution failed. Buffer capacity {} B is insufficient for model output size {} B",
            outputBufferSize,
            requiredOutputSize);
    }

    const ov::Tensor inputTensor(inputElementType, inputShape, inputBuffer);
    inferRequest.set_input_tensor(inputTensor);

    const ov::Tensor outputTensor(outputElementType, outputShape, outputBuffer);
    inferRequest.set_output_tensor(0, outputTensor);

    inferRequest.infer();
}
}
