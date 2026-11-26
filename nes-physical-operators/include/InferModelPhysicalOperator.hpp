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

#include <Interface/Record.hpp>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <CompilationContext.hpp>
#include <Model.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

namespace detail
{
struct ThreadLocalRuntimeWrapper;
}

/// @brief Physical operator that runs model inference on each record. With VARSIZED fields each input field is one input tensor
/// and each output field one output tensor (raw bytes in the tensors' element types); with FLOAT32 fields the fields are the
/// elements of the one input and output tensor.
class InferModelPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    InferModelPhysicalOperator(
        CompiledModel model,
        std::vector<QualifiedIdentifier> inputFieldNames,
        std::vector<QualifiedIdentifier> outputFieldNames,
        bool varsizedInput,
        bool varsizedOutput);

    void setup(ExecutionContext& executionCtx, CompilationContext& compilationContext) const override;
    void execute(ExecutionContext& ctx, Record& record) const override;
    void terminate(ExecutionContext& executionCtx) const override;

    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

private:
    /// shared_ptr to keep `PhysicalOperator` copyable (its type-erasure returns the concrete
    /// op by value) while giving us a stable address we can pass into `nautilus::invoke`.
    std::shared_ptr<detail::ThreadLocalRuntimeWrapper> threadLocal;
    std::vector<QualifiedIdentifier> inputFieldNames;
    std::vector<QualifiedIdentifier> outputFieldNames;
    bool varsizedInput;
    bool varsizedOutput;
    std::optional<PhysicalOperator> child;
};

}
