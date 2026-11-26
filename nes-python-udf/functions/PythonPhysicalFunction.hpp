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

#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <UdfDescriptor.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <Arena.hpp>

namespace NES
{
class CompilationContext;
struct PythonUdfInterpreterExecutable;

/// The compiler of an INLINE UDF decides which runtime its code calls: Codon's (seq_*, the Codon plugins) or Numba's.
enum class InlineUdfRuntime : uint8_t
{
    Codon,
    Numba
};

class TableUdfExecutable;

/// The executable of a table-valued Python UDF (RETURNS TABLE) that Codon compiled (compilePythonTableUdf): JIT-compiled once,
/// for UDFPhysicalOperator in all execution modes.
[[nodiscard]] std::shared_ptr<TableUdfExecutable> createPythonTableUdfExecutable(const CompiledInlineUdf& compiled);

class PythonPhysicalFunction final
{
public:
    /// `compiled` is the UDF as Codon or Numba (`runtime`) compiled it for `argumentTypes` and `returnType`.
    PythonPhysicalFunction(
        const CompiledInlineUdf& compiled,
        std::vector<PhysicalFunction> arguments,
        std::vector<DataType> argumentTypes,
        DataType returnType,
        /// NOLINTNEXTLINE(fuchsia-default-arguments-declarations)
        InlineUdfRuntime runtime = InlineUdfRuntime::Codon);

    [[nodiscard]] VarVal execute(const Record& record, ArenaRef& arena) const;
    void setupSelf(CompilationContext& compilationContext) const;

private:
    std::vector<PhysicalFunction> arguments;
    std::vector<DataType> argumentTypes;
    DataType returnType;
    InlineUdfRuntime runtime;
    std::string symbolName;
    std::string llvmBitcode;
    std::string interpreterLlvmBitcode;
    mutable std::shared_ptr<PythonUdfInterpreterExecutable> interpreterExecutable;
};

static_assert(PhysicalFunctionConcept<PythonPhysicalFunction>);
}
