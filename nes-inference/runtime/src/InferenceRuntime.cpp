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
std::vector<std::unique_ptr<RuntimeBackend>> createRuntimeBackends(const CompiledModel& model, size_t workers)
{
    return OpenVinoRuntimeBackend::createPerWorker(model, workers);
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

std::vector<InferenceRuntime> InferenceRuntime::createPerWorker(const CompiledModel& model, size_t workers)
{
    auto backends = createRuntimeBackends(model, workers);
    std::vector<InferenceRuntime> runtimes(backends.size());
    for (size_t worker = 0; worker < backends.size(); ++worker)
    {
        runtimes[worker].attach(std::move(backends[worker]));
    }
    return runtimes;
}

void InferenceRuntime::setup(const CompiledModel& model)
{
    attach(std::move(createRuntimeBackends(model, 1).front()));
}

void InferenceRuntime::attach(std::unique_ptr<RuntimeBackend> backend)
{
    impl->backend = std::move(backend);
    const auto& metadata = impl->backend->getMetadata();

    this->inputShape = metadata.inputShape;
    this->nDim = metadata.nDim;
    this->functionName = metadata.functionName;

    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    this->inputData = std::make_unique<std::byte[]>(metadata.inputSize);
    this->inputSize = metadata.inputSize;
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    this->outputData = std::make_unique<std::byte[]>(metadata.outputSize);
    this->outputSize = metadata.outputSize;
}

void InferenceRuntime::infer()
{
    if (impl->backend == nullptr)
    {
        throw NES::InferenceRuntimeFailure("Model Execution failed. Runtime backend was not set up");
    }

    impl->backend->infer(inputData.get(), inputSize, outputData.get(), outputSize);
}

}
