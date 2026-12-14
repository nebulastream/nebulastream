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
#include <optional>
#include <sstream>
#include <string>
#include <vector>
#include <openvino/core/any.hpp>
#include <openvino/core/model.hpp>
#include <openvino/core/shape.hpp>
#include <openvino/core/type/element_type.hpp>
#include <openvino/core/type.hpp>
#include <openvino/core/type/float16.hpp>
#include <openvino/op/constant.hpp>
#include <openvino/op/parameter.hpp>
#include <openvino/op/result.hpp>
#include <openvino/runtime/core.hpp>
#include <openvino/runtime/properties.hpp>
#include <openvino/runtime/tensor.hpp>

namespace NES
{

namespace
{
/// Process-wide OpenVINO runtime: one `ov::Core` and the models read from it, behind one
/// lock. The core, its cache, and the mutex share a single lifetime and are torn down together at process exit.
///
/// Every worker thread running the same operator calls `setup` with the same model, and `read_model` takes seconds
/// for a large one, so the parsed model is cached and reused across threads. The cache does not keep a parsed model
/// alive: the handles from `load` and the compiled models do, so it is freed with the last operator that uses it.
///
/// A compiled model holds one graph per stream and an inference locks its graph. Without streams, each worker thread
/// compiles its own model so its inferences never wait. With N streams, worker threads share one compiled model
/// and its weights, and at most N of their inferences run at once.
class OpenVinoRuntime
{
public:
    static OpenVinoRuntime& instance()
    {
        static OpenVinoRuntime runtime;
        return runtime;
    }

    ov::CompiledModel compile(const CompiledModel& model, std::optional<size_t> streams)
    {
        const std::scoped_lock lock(mutex);
        /// Without pinning disabled, OpenVINO pins every worker thread that runs an inference to the same core.
        ov::AnyMap properties{
            ov::hint::execution_mode(ov::hint::ExecutionMode::ACCURACY),
            ov::hint::performance_mode(ov::hint::PerformanceMode::LATENCY),
            ov::hint::enable_cpu_pinning(false)};
        if (streams)
        {
            /// OpenVINO caps the streams at the number of cores.
            properties.insert(ov::num_streams(static_cast<int>(*streams)));
        }
        auto compiled = core.compile_model(getOrRead(model), "CPU", properties);
        NES_INFO(
            "OpenVINO compiled model: num_streams={}, inference_num_threads={}, performance_mode={}, execution_mode={}, "
            "inference_precision={}, enable_cpu_pinning={}",
            compiled.get_property(ov::num_streams.name()).as<std::string>(),
            compiled.get_property(ov::inference_num_threads.name()).as<std::string>(),
            compiled.get_property(ov::hint::performance_mode.name()).as<std::string>(),
            compiled.get_property(ov::hint::execution_mode.name()).as<std::string>(),
            compiled.get_property(ov::hint::inference_precision.name()).as<std::string>(),
            compiled.get_property(ov::hint::enable_cpu_pinning.name()).as<std::string>());
        return compiled;
    }

    std::shared_ptr<ov::Model> load(const CompiledModel& model)
    {
        const std::scoped_lock lock(mutex);
        return getOrRead(model);
    }

    size_t estimateStreamMemory(const CompiledModel& model)
    {
        const std::scoped_lock lock(mutex);
        size_t bytes = 0;
        for (const auto& node : getOrRead(model)->get_ordered_ops())
        {
            if (ov::is_type<ov::op::v0::Constant>(node) || ov::is_type<ov::op::v0::Parameter>(node) || ov::is_type<ov::op::v0::Result>(node))
            {
                continue;
            }
            for (const auto& output : node->outputs())
            {
                if (output.get_partial_shape().is_static())
                {
                    bytes += ov::shape_size(output.get_shape()) * output.get_element_type().size();
                }
            }
        }
        return bytes;
    }

private:
    OpenVinoRuntime() = default;

    std::shared_ptr<ov::Model> getOrRead(const CompiledModel& model)
    {
        /// The payload buffer is ref-counted and shared by every copy of a model, so its address identifies the model.
        /// An entry is a hit if its payload is the same buffer and its parsed model is still alive; an entry whose payload
        /// or parsed model has expired is dropped.
        const auto* payloadOwner = model.getBackendModel().modelGraph.buffer.get();
        for (auto entry = cache.begin(); entry != cache.end();)
        {
            const auto payload = entry->payload.lock();
            auto parsed = entry->model.lock();
            if (!payload || !parsed)
            {
                entry = cache.erase(entry);
                continue;
            }
            if (payload.get() == payloadOwner)
            {
                return parsed;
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
        std::weak_ptr<ov::Model> model;
    };

    ov::Core core;
    std::mutex mutex;
    std::vector<CacheEntry> cache;
};
}

RuntimeMetadata OpenVinoRuntimeBackend::setup(const CompiledModel& model, std::optional<size_t> streams)
{
    compiledModel = OpenVinoRuntime::instance().compile(model, streams);

    inferRequest = compiledModel.create_infer_request();
    inputElementType = compiledModel.input(0).get_element_type();
    inputShape = compiledModel.input(0).get_shape();
    outputElementType = compiledModel.output(0).get_element_type();
    outputShape = compiledModel.output(0).get_shape();
    /// When other element types are supported, use inputElementType.size()/outputElementType.size() instead of sizeof(float).
    requiredInputSize = sizeof(float) * ov::shape_size(inputShape);
    requiredOutputSize = sizeof(float) * ov::shape_size(outputShape);

    return RuntimeMetadata{
        .inputShape = model.getInputShape(),
        .nDim = model.getNDim(),
        .functionName = model.getFunctionName(),
        .inputSize = model.inputSize(),
        .outputSize = model.outputSize()};
}

std::shared_ptr<const void> OpenVinoRuntimeBackend::load(const CompiledModel& model) const
{
    return OpenVinoRuntime::instance().load(model);
}

size_t OpenVinoRuntimeBackend::estimateStreamMemory(const CompiledModel& model) const
{
    return OpenVinoRuntime::instance().estimateStreamMemory(model);
}

std::unique_ptr<RuntimeBackend> OpenVinoRuntimeBackend::share() const
{
    auto shared = std::make_unique<OpenVinoRuntimeBackend>();
    shared->compiledModel = compiledModel;
    shared->inferRequest = shared->compiledModel.create_infer_request();
    shared->inputElementType = inputElementType;
    shared->inputShape = inputShape;
    shared->outputElementType = outputElementType;
    shared->outputShape = outputShape;
    shared->requiredInputSize = requiredInputSize;
    shared->requiredOutputSize = requiredOutputSize;
    return shared;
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
