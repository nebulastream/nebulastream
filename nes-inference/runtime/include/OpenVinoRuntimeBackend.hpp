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

#pragma once

#include <cstddef>
#include <memory>
#include <span>
#include <utility>
#include <vector>
#include <openvino/core/shape.hpp>
#include <openvino/core/type/element_type.hpp>
#include <openvino/runtime/compiled_model.hpp>
#include <openvino/runtime/infer_request.hpp>
#include <InferenceRuntime.hpp>
#include <Model.hpp>
#include <RuntimeBackend.hpp>
#include <SharedInferenceModelImpl.hpp>

namespace NES
{

/// One OpenVINO compiled model with a stream per concurrent inference (THROUGHPUT mode).
struct OpenVinoSharedModel final : SharedInferenceModel::Impl
{
    OpenVinoSharedModel(ov::CompiledModel compiledModel, std::vector<TensorSpec> inputs)
        : Impl(std::move(inputs)), compiledModel(std::move(compiledModel))
    {
    }

    [[nodiscard]] std::unique_ptr<RuntimeBackend> createBackend(std::shared_ptr<const SharedInferenceModel> model) const override;

    ov::CompiledModel compiledModel;
};

class OpenVinoRuntimeBackend final : public RuntimeBackend
{
public:
    void setup(const CompiledModel& model) override;
    /// An infer request of a shared model, whose inferences run on the model's stream threads.
    void setup(std::shared_ptr<const SharedInferenceModel> model);
    void setInput(size_t index, const std::byte* data, size_t size) override;
    void infer() override;
    [[nodiscard]] std::span<const std::byte> getOutput(size_t index) override;

private:
    void setInputs(const std::vector<TensorSpec>& specs);

    /// Owned by this worker thread alone, so its inferences never wait on another thread's (see `OpenVinoRuntime`).
    ov::CompiledModel compiledModel;
    /// Set instead of `compiledModel` for an infer request of a shared model.
    std::shared_ptr<const SharedInferenceModel> sharedModel;
    ov::InferRequest inferRequest;
    std::vector<TensorSpec> inputs;
    std::vector<ov::element::Type> inputTypes;
};
}
