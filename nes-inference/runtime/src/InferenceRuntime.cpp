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

#include <InferenceRuntime.hpp>

#include <cstddef>
#include <memory>
#include <span>
#include <string>
#include <utility>
#include <vector>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <OpenVinoRuntimeBackend.hpp>
#include <RuntimeBackend.hpp>

namespace NES
{

namespace
{

/// OpenVINO is the only backend today. Additional backends plug in by
/// implementing `RuntimeBackend` and being selected here.
std::unique_ptr<RuntimeBackend> createRuntimeBackend()
{
    return std::make_unique<OpenVinoRuntimeBackend>();
}

}

struct InferenceRuntime::Impl
{
    std::unique_ptr<RuntimeBackend> backend;
};

InferenceRuntime::InferenceRuntime() : impl(std::make_unique<Impl>())
{
}

InferenceRuntime::~InferenceRuntime() = default;
InferenceRuntime::InferenceRuntime(InferenceRuntime&&) noexcept = default;
InferenceRuntime& InferenceRuntime::operator=(InferenceRuntime&&) noexcept = default;

void InferenceRuntime::setup(const CompiledModel& model)
{
    impl->backend = createRuntimeBackend();
    impl->backend->setup(model);
    createStaging(model.getInputs());
}

void InferenceRuntime::setup(std::shared_ptr<const SharedInferenceModel> model)
{
    const auto& inputs = model->getInputs();
    auto backend = std::make_unique<OpenVinoRuntimeBackend>();
    backend->setup(std::move(model));
    impl->backend = std::move(backend);
    createStaging(inputs);
}

void InferenceRuntime::createStaging(const std::vector<TensorSpec>& inputs)
{
    const auto& first = inputs.front();
    if (inputs.size() == 1 && first.isStatic())
    {
        stagingSize = elementSize(first.type) * first.elementCount();
        /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
        staging = std::make_unique<std::byte[]>(stagingSize);
    }
}

void InferenceRuntime::setInput(const size_t index, const std::byte* data, const size_t size)
{
    if (impl->backend == nullptr)
    {
        throw NES::InferenceRuntimeFailure("Model Execution failed. Runtime backend was not set up");
    }
    impl->backend->setInput(index, data, size);
}

void InferenceRuntime::infer()
{
    if (impl->backend == nullptr)
    {
        throw NES::InferenceRuntimeFailure("Model Execution failed. Runtime backend was not set up");
    }
    impl->backend->infer();
}

std::span<const std::byte> InferenceRuntime::getOutput(const size_t index)
{
    if (impl->backend == nullptr)
    {
        throw NES::InferenceRuntimeFailure("Model Execution failed. Runtime backend was not set up");
    }
    return impl->backend->getOutput(index);
}

}
