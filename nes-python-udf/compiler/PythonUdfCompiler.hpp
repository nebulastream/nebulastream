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
#include <cstdint>
#include <string>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <UdfDescriptor.hpp>

namespace llvm
{
class Module;
}

namespace NES
{

/// Throws QueryCompilerError unless the module defines `symbol` and calls only what the worker provides: the functions of
/// PythonUdfRuntimeSymbolNames, the native functions of the loaded Codon plugins, and LLVM intrinsics. compilePythonUdf
/// checks this, and the worker checks it again before it runs bitcode that another process compiled.
void validatePythonUdfModule(const llvm::Module& module, const std::string& symbol);

/// Like validatePythonUdfModule for a UDF compiled by Numba: the module may call NumbaRuntimeSymbolNames (functions and
/// globals), PythonUdfRuntimeSymbolNames and LLVM intrinsics.
void validateNumbaUdfModule(const llvm::Module& module, const std::string& symbol);

/// The pipeline and interpreter bitcode of a UDF that Numba compiled into `bitcode`, which defines `symbol` with the ABI of the
/// Codon entry (createPythonUdfSource) for `argumentTypes` and `returnType`: adds the interpreter's entry point, keeps only the
/// entry points external, removes dead code (also Numba's wrapper for calls from Python) and validates both.
[[nodiscard]] CompiledInlineUdf finishNumbaUdf(
    const std::string& bitcode, const std::string& symbol, const std::vector<DataType>& argumentTypes, const DataType& returnType);

/// Loads the Codon plugins that NES ships (once per process): Codon reads their modules when it compiles a UDF, and the
/// worker needs their native functions for a compiled UDF that calls them, also if another process compiled it.
void loadCodonPlugins();

/// The interpreter's entry point of a compiled Python UDF whose pipeline entry point is `symbol`.
[[nodiscard]] std::string interpreterSymbolName(const std::string& symbol);

/// Compiles a Python UDF body with Codon into LLVM bitcode for the query pipeline and for the interpreter, with the entry
/// points `symbol` and interpreterSymbolName(symbol). The entry points take `argumentTypes`; the body receives the arguments
/// for which `bodyNullable` is set as Optional, and for a NULL in another nullable argument the result is NULL without a
/// call. With `pythonCompat` (PYTHON_COMPAT), Codon compiles with its Python numerics. Throws QueryCompilerError if Codon
/// cannot compile it.
[[nodiscard]] CompiledInlineUdf compilePythonUdf(
    const std::string& symbol,
    const std::vector<std::string>& parameterNames,
    const std::string& body,
    const std::vector<DataType>& argumentTypes,
    const DataType& returnType,
    const std::vector<std::string>& importPaths,
    const std::vector<uint64_t>& bytesArguments,
    const std::vector<bool>& bodyNullable,
    bool pythonCompat);

/// A cell of the rows that a table-valued Python UDF returns (compilePythonTableUdf): the value of a scalar column at offset
/// 0 (in the column's type, BOOLEAN and CHAR as one byte), or the data pointer of a VARSIZED one and its size at offset 8; the
/// NULL flag at offset 16.
struct PythonUdfTableCell
{
    uint64_t value;
    int64_t size;
    uint8_t isNull;
};
static_assert(sizeof(PythonUdfTableCell) == 24 && offsetof(PythonUdfTableCell, size) == 8 && offsetof(PythonUdfTableCell, isNull) == 16);

/// The entry point of a compiled table-valued Python UDF: arguments as an array of PythonUdfAbiValue (as the interpreter's entry
/// of a scalar UDF), the rows (`columns` PythonUdfTableCell per row, in the UDF's call memory) and their number; 0 on success,
/// else the error message in the UdfErrorHolder.
using PythonTableUdfEntryPoint = int8_t (*)(void* arguments, int8_t** rows, int64_t* rowCount, void* error);

/// Compiles a table-valued Python UDF (RETURNS TABLE) with Codon into LLVM bitcode with the entry point `symbol`
/// (PythonTableUdfEntryPoint), for all execution modes; see compilePythonUdf for the other parameters.
[[nodiscard]] CompiledInlineUdf compilePythonTableUdf(
    const std::string& symbol,
    const std::vector<std::string>& parameterNames,
    const std::string& body,
    const std::vector<DataType>& argumentTypes,
    const std::vector<UdfReturnColumn>& columns,
    const std::vector<std::string>& importPaths,
    const std::vector<uint64_t>& bytesArguments,
    const std::vector<bool>& bodyNullable,
    bool pythonCompat);

/// The argument types of the compiled `lower` of an aggregate UDF whose arguments have `argumentTypes`: per argument a VARSIZED
/// column (bytes), a second one with the offsets for a VARSIZED argument, and the number of rows (INT64), all NOT NULL.
[[nodiscard]] std::vector<DataType> aggregateUdfLowerArgumentTypes(const std::vector<DataType>& argumentTypes);

/// Compiles the `lower` of an aggregate UDF (CREATE AGGREGATE FUNCTION): the ENTRYPOINT function receives a state object whose
/// `rows` hold the argument rows of a group and window as columns. The entry point takes aggregateUdfLowerArgumentTypes.
[[nodiscard]] CompiledInlineUdf
compilePythonAggregateUdf(const std::string& symbol, const UdfDescriptor& udf, const std::vector<std::string>& importPaths);

/// A UDF named by its entry point, expressed as the inline function the Codon path compiles: the ENTRYPOINT module is
/// imported and called from a generated body.
[[nodiscard]] InlineUdfSource codonUdfSource(const UdfDescriptor& descriptor, const std::vector<DataType>& inputTypes);

/// Where Codon looks for imported modules: `configured` plus NES_UDF_PATH.
[[nodiscard]] std::vector<std::string> codonImportPaths(const std::vector<std::string>& configured);

}
