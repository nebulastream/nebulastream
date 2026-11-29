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
#include <map>
#include <memory>
#include <mutex>
#include <ranges>
#include <span>
#include <sstream>
#include <string>
#include <vector>
#include <openvino/core/model.hpp>
#include <openvino/core/partial_shape.hpp>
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
/// Process-wide OpenVINO runtime: one `ov::Core` and the models read from it, behind one
/// lock. The core, its cache, and the mutex share a single lifetime and are torn down together at process exit.
///
/// Every worker thread running the same operator calls `setup` with the same model, and `read_model` takes seconds
/// for a large one, so the parsed model is cached and reused across threads.
///
/// Each worker thread still compiles its own model: a compiled model holds one graph per stream and an inference
/// locks its graph, so worker threads sharing one compiled model would run their inferences one after another.
ov::PartialShape toPartialShape(const TensorSpec& tensor)
{
    ov::PartialShape shape;
    for (const auto dim : tensor.shape)
    {
        shape.push_back(dim == DynamicDimension ? ov::Dimension::dynamic() : ov::Dimension(dim));
    }
    return shape;
}

ov::element::Type toOpenVinoType(const TensorElementType type)
{
    switch (type)
    {
        case TensorElementType::F32:
            return ov::element::f32;
        case TensorElementType::F64:
            return ov::element::f64;
        case TensorElementType::F16:
            return ov::element::f16;
        case TensorElementType::BF16:
            return ov::element::bf16;
        case TensorElementType::I8:
            return ov::element::i8;
        case TensorElementType::I16:
            return ov::element::i16;
        case TensorElementType::I32:
            return ov::element::i32;
        case TensorElementType::I64:
            return ov::element::i64;
        case TensorElementType::U8:
            return ov::element::u8;
        case TensorElementType::U16:
            return ov::element::u16;
        case TensorElementType::U32:
            return ov::element::u32;
        case TensorElementType::U64:
            return ov::element::u64;
        case TensorElementType::BOOLEAN:
            return ov::element::boolean;
    }
    std::unreachable();
}

class OpenVinoRuntime
{
public:
    static OpenVinoRuntime& instance()
    {
        static OpenVinoRuntime runtime;
        return runtime;
    }

    /// The lock covers only the cache of read models, so the threads that set up one operator compile at the same time.
    /// `ov::Core` is thread-safe, and the CPU plugin compiles a clone of the model. Concurrent compiles need the port's
    /// shared-ops-optimization-thread-safe.patch.
    ov::CompiledModel compile(const CompiledModel& model)
    {
        std::shared_ptr<ov::Model> readModel;
        {
            const std::scoped_lock lock(mutex);
            readModel = getOrRead(model);
        }
        /// Without pinning disabled, OpenVINO pins every worker thread that runs an inference to the same core.
        return core.compile_model(
            readModel,
            "CPU",
            ov::hint::execution_mode(ov::hint::ExecutionMode::ACCURACY),
            ov::hint::performance_mode(ov::hint::PerformanceMode::LATENCY),
            ov::hint::enable_cpu_pinning(false));
    }

    /// One compiled model for `streams` concurrent inferences: the CPU plugin keeps one graph (intermediate buffers) per stream
    /// and shares the weights, and runs the inferences of each stream on a thread of its own.
    ov::CompiledModel compileShared(const CompiledModel& model, const size_t streams)
    {
        std::shared_ptr<ov::Model> readModel;
        {
            const std::scoped_lock lock(mutex);
            readModel = getOrRead(model);
        }
        return core.compile_model(
            readModel,
            "CPU",
            ov::hint::execution_mode(ov::hint::ExecutionMode::ACCURACY),
            ov::hint::performance_mode(ov::hint::PerformanceMode::THROUGHPUT),
            ov::num_streams(static_cast<int>(streams)),
            ov::inference_num_threads(static_cast<int>(streams)),
            ov::hint::enable_cpu_pinning(false));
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

        ov::Tensor weights(ov::element::u8, {modelBin.size()});
        if (!modelBin.empty())
        {
            std::memcpy(weights.data<std::uint8_t>(), modelBin.data(), modelBin.size());
        }

        auto openVinoModel = core.read_model(modelXml, weights);
        /// The batch dimension is 1 (one tuple per inference); other dynamic dimensions stay dynamic.
        std::map<ov::Output<ov::Node>, ov::PartialShape> shapes;
        for (size_t index = 0; index < model.getInputs().size(); ++index)
        {
            shapes.emplace(openVinoModel->input(index), toPartialShape(model.getInputs().at(index)));
        }
        openVinoModel->reshape(shapes);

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

std::shared_ptr<const SharedInferenceModel> SharedInferenceModel::compile(const CompiledModel& model, const size_t streams)
{
    PRECONDITION(streams > 0, "A shared model needs at least one stream");
    auto impl = std::make_unique<OpenVinoSharedModel>(OpenVinoRuntime::instance().compileShared(model, streams), model.getInputs());
    const auto actual = impl->compiledModel.get_property(ov::num_streams);
    NES_INFO("Compiled a shared model with {} streams (asked for {})", actual.num, streams);
    return std::make_shared<const SharedInferenceModel>(std::move(impl));
}

SharedInferenceModel::SharedInferenceModel(std::unique_ptr<Impl> impl) : impl(std::move(impl))
{
}

SharedInferenceModel::~SharedInferenceModel() = default;

const std::vector<TensorSpec>& SharedInferenceModel::getInputs() const
{
    return impl->inputs;
}

std::unique_ptr<RuntimeBackend> OpenVinoSharedModel::createBackend(std::shared_ptr<const SharedInferenceModel> model) const
{
    auto backend = std::make_unique<OpenVinoRuntimeBackend>();
    backend->setup(std::move(model));
    return backend;
}

void OpenVinoRuntimeBackend::setInputs(const std::vector<TensorSpec>& specs)
{
    inputs = specs;
    inputTypes = inputs | std::views::transform([](const TensorSpec& tensor) { return toOpenVinoType(tensor.type); }) | std::ranges::to<std::vector>();
}

void OpenVinoRuntimeBackend::setup(const CompiledModel& model)
{
    compiledModel = OpenVinoRuntime::instance().compile(model);
    inferRequest = compiledModel.create_infer_request();
    setInputs(model.getInputs());
}

void OpenVinoRuntimeBackend::setup(std::shared_ptr<const SharedInferenceModel> model)
{
    sharedModel = std::move(model);
    /// ov::CompiledModel is a handle; create_infer_request does not change the model.
    auto compiled = dynamic_cast<const OpenVinoSharedModel&>(sharedModel->implementation()).compiledModel;
    inferRequest = compiled.create_infer_request();
    setInputs(sharedModel->getInputs());
}

void OpenVinoRuntimeBackend::setInput(const size_t index, const std::byte* data, const size_t size)
{
    const auto& tensor = inputs.at(index);
    const auto element = elementSize(tensor.type);
    if (size % element != 0)
    {
        throw NES::InferenceRuntimeFailure(
            "Model input '{}' got {} B, which is no whole number of {} elements ({} B each)", tensor.name, size, elementTypeName(tensor.type), element);
    }
    const auto elements = size / element;
    /// The static dimensions fix the number of elements, or, with a dynamic one, the extent of that one.
    size_t staticElements = 1;
    for (const auto dim : tensor.shape)
    {
        if (dim != DynamicDimension)
        {
            staticElements *= static_cast<size_t>(dim);
        }
    }
    ov::Shape shape;
    for (const auto dim : tensor.shape)
    {
        if (dim != DynamicDimension)
        {
            shape.push_back(static_cast<size_t>(dim));
        }
        else if (staticElements != 0 && elements % staticElements == 0)
        {
            shape.push_back(elements / staticElements);
        }
        else
        {
            throw NES::InferenceRuntimeFailure(
                "Model input '{}' got {} elements, which do not fit its shape {}", tensor.name, elements, tensor.toString());
        }
    }
    if (ov::shape_size(shape) != elements)
    {
        throw NES::InferenceRuntimeFailure(
            "Model input '{}' got {} B, but its shape {} needs {} B", tensor.name, size, tensor.toString(), ov::shape_size(shape) * element);
    }
    /// The tensor wraps the caller's data, which stays valid during the inference; OpenVINO does not write to inputs.
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast) ov::Tensor takes a mutable pointer
    const ov::Tensor input(inputTypes.at(index), shape, const_cast<std::byte*>(data));
    inferRequest.set_input_tensor(index, input);
}

void OpenVinoRuntimeBackend::infer()
{
    /// With a shared model of several streams, OpenVINO runs the inference on the thread of a free stream, which uses that
    /// stream's graph, and the calling thread waits.
    inferRequest.infer();
}

std::span<const std::byte> OpenVinoRuntimeBackend::getOutput(const size_t index)
{
    /// The output tensor belongs to the infer request and keeps its memory until the next inference.
    const auto output = inferRequest.get_output_tensor(index);
    return {static_cast<const std::byte*>(output.data()), output.get_byte_size()};
}

}
