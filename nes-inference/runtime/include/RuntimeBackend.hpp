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
#include <string>
#include <vector>
#include <Model.hpp>

namespace NES
{
struct RuntimeMetadata
{
    std::vector<size_t> inputShape;
    size_t nDim = 0;
    std::string functionName;
    size_t inputSize = 0;
    size_t outputSize = 0;
};

class RuntimeBackend
{
public:
    virtual ~RuntimeBackend() = default;

    /// Without streams, the backend compiles a model of its own. With streams, the compiled model runs that many
    /// inferences at once and can be shared through `share`.
    virtual RuntimeMetadata setup(const CompiledModel& model, std::optional<size_t> streams) = 0;
    /// A backend on the same compiled model, with its own inference state.
    [[nodiscard]] virtual std::unique_ptr<RuntimeBackend> share() const = 0;
    /// Prepares `model` once for all backends that set it up, and keeps it prepared as long as the returned handle lives.
    [[nodiscard]] virtual std::shared_ptr<const void> load(const CompiledModel& model) const = 0;
    /// Upper bound of the intermediate results one inference holds: the sum of all intermediate tensor sizes, ignoring
    /// that the backend reuses memory between them.
    [[nodiscard]] virtual size_t estimateStreamMemory(const CompiledModel& model) const = 0;
    virtual void infer(std::byte* inputBuffer, size_t inputBufferSize, std::byte* outputBuffer, size_t outputBufferSize) = 0;
};
}
