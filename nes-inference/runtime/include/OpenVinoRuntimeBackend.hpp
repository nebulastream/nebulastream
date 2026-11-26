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
#include <span>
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
    void setup(const CompiledModel& model) override;
    void setInput(size_t index, const std::byte* data, size_t size) override;
    void infer() override;
    [[nodiscard]] std::span<const std::byte> getOutput(size_t index) override;

private:
    /// Owned by this worker thread alone, so its inferences never wait on another thread's (see `OpenVinoRuntime`).
    ov::CompiledModel compiledModel;
    ov::InferRequest inferRequest;
    std::vector<TensorSpec> inputs;
    std::vector<ov::element::Type> inputTypes;
};
}
