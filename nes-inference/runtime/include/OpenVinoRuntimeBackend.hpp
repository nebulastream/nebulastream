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
#include <optional>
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
    RuntimeMetadata setup(const CompiledModel& model, std::optional<size_t> streams) override;
    [[nodiscard]] std::unique_ptr<RuntimeBackend> share() const override;
    [[nodiscard]] std::shared_ptr<const void> load(const CompiledModel& model) const override;
    [[nodiscard]] size_t estimateStreamMemory(const CompiledModel& model) const override;
    void infer(std::byte* inputBuffer, size_t inputBufferSize, std::byte* outputBuffer, size_t outputBufferSize) override;

private:
    /// Ref-counted handle: backends created by `share` hold the same compiled model.
    ov::CompiledModel compiledModel;
    ov::InferRequest inferRequest;
    ov::element::Type inputElementType;
    ov::Shape inputShape;
    ov::element::Type outputElementType;
    ov::Shape outputShape;
    /// Byte sizes the model's own shape/dtype imply, computed once in `setup` and
    /// checked against the caller's buffers on every `infer`.
    size_t requiredInputSize = 0;
    size_t requiredOutputSize = 0;
};
}
