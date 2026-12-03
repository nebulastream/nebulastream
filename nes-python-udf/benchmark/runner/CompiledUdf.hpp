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
#include <PythonUdfCompiler.hpp>
#include <PythonUdfRuntime.hpp>
#include <PythonUdfSettings.hpp>
#include <UdfDescriptor.hpp>

namespace llvm::orc
{
class LLJIT;
}

namespace NES
{
/// What CREATE FUNCTION says about an INLINE UDF.
struct InlineUdfSpec
{
    std::string compiler = "Codon";
    std::string entrypoint;
    std::vector<std::string> importPaths;
    UdfModulePaths modulePaths;
    PythonUdfSettings settings;
    std::vector<DataType> argumentTypes;
    /// The positions of the arguments that the function receives as bytes (VARSIZED BYTES).
    std::vector<uint64_t> bytesArguments;
    DataType returnType;
    bool pythonCompat = false;
};

/// The NES type `name` (INT64, VARSIZED, ...); throws for an unknown one.
DataType dataType(const std::string& name, DataType::NULLABLE nullable);

/// Compiles the UDF as CREATE FUNCTION does.
CompiledInlineUdf compileUdf(const InlineUdfSpec& spec);

/// The entry point of a compiled UDF; keeps the JIT alive for as long as it is used.
struct JittedUdf
{
    using EntryPoint = uint8_t (*)(PythonUdfAbiValue*, PythonUdfAbiValue*, UdfErrorHolder*);

    JittedUdf(std::unique_ptr<llvm::orc::LLJIT> jit, EntryPoint entry);
    JittedUdf(JittedUdf&&) noexcept;
    JittedUdf& operator=(JittedUdf&&) noexcept;
    JittedUdf(const JittedUdf&) = delete;
    JittedUdf& operator=(const JittedUdf&) = delete;
    ~JittedUdf();

    std::unique_ptr<llvm::orc::LLJIT> jit;
    EntryPoint entry;
};

/// Makes the interpreter entry point of a compiled UDF callable, with LLVM ORC. The JIT resolves the runtime functions of the worker.
JittedUdf jitUdf(const CompiledInlineUdf& compiled, bool numba, bool optimize);
}
