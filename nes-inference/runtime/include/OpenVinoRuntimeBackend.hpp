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
#include <vector>
#include <openvino/core/shape.hpp>
#include <openvino/core/type/element_type.hpp>
#include <openvino/runtime/compiled_model.hpp>
#include <openvino/runtime/infer_request.hpp>
#include <Model.hpp>
#include <RuntimeBackend.hpp>

namespace NES
{
class OpenVinoRuntimeBackend final : public RuntimeBackend
{
public:
    /// Compiles `model` once, with one OpenVINO graph per worker thread (`CPU_CALLER_THREAD_GRAPHS`), and returns one
    /// backend per worker thread. Backend i owns the infer request bound to graph i, so the worker threads share the
    /// model's weights but never wait for each other's inferences.
    static std::vector<std::unique_ptr<RuntimeBackend>> createPerWorker(const CompiledModel& model, size_t workers);

    OpenVinoRuntimeBackend(std::shared_ptr<ov::CompiledModel> compiledModel, RuntimeMetadata metadata);

    [[nodiscard]] const RuntimeMetadata& getMetadata() const override { return metadata; }

    void infer(std::byte* inputBuffer, size_t inputBufferSize, std::byte* outputBuffer, size_t outputBufferSize) override;

private:
    /// Shared by the backends of all worker threads for this model; keeps the graphs alive until the last one goes.
    std::shared_ptr<ov::CompiledModel> compiledModel;
    /// Used by one worker thread alone. OpenVINO binds it to one graph of `compiledModel` for its whole life.
    ov::InferRequest inferRequest;
    RuntimeMetadata metadata;
    ov::element::Type inputElementType;
    ov::Shape inputShape;
    ov::element::Type outputElementType;
    ov::Shape outputShape;
    /// Byte sizes the model's own shape/dtype imply, computed once in the constructor and
    /// checked against the caller's buffers on every `infer`.
    size_t requiredInputSize = 0;
    size_t requiredOutputSize = 0;
};
}
