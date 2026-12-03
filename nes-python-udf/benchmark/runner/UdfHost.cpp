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

/// A compiled INLINE UDF behind a C interface, as a shared library: the Python processes of OUT_OF_PROCESS UDFs call it through ctypes
/// (benchmark/kaggle/udfs_compiled/compiled_udf.py). This separates what compiling a UDF gains from what inlining it into the query gains.

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <exception>
#include <mutex>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <vector>

#include <CompiledUdf.hpp>
#include <DataTypes/DataType.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <PythonUdfRuntime.hpp>

namespace
{
void writeError(char* error, const size_t errorSize, const std::string_view message)
{
    if (errorSize == 0)
    {
        return;
    }
    const auto length = std::min(message.size(), errorSize - 1);
    std::memcpy(error, message.data(), length);
    error[length] = 0;
}
}

/// Compiles the UDF (or takes it from the compile cache). `argumentTypes` are NES type names separated by commas, all NOT NULL; BYTES is a
/// VARSIZED that the function receives as bytes. Returns the handle for nes_udf_host_call, or nullptr with a message in `error`.
extern "C" void* nes_udf_host_load(
    const char* entrypoint, const char* importPath, const char* argumentTypes, const char* returnType, char* error, const size_t errorSize)
{
    try
    {
        static std::once_flag plugins;
        std::call_once(plugins, [] { NES::loadBuiltinPlugins(); });
        NES::InlineUdfSpec spec;
        spec.entrypoint = entrypoint;
        spec.importPaths = {importPath};
        spec.returnType = NES::dataType(returnType, NES::DataType::NULLABLE::IS_NULLABLE);
        std::stringstream types{argumentTypes};
        for (std::string type; std::getline(types, type, ',');)
        {
            if (type == "BYTES")
            {
                spec.bytesArguments.push_back(spec.argumentTypes.size());
                type = "VARSIZED";
            }
            spec.argumentTypes.push_back(NES::dataType(type, NES::DataType::NULLABLE::NOT_NULLABLE));
        }
        return new NES::JittedUdf(NES::jitUdf(NES::compileUdf(spec), false, true)); /// NOLINT(cppcoreguidelines-owning-memory): lives as long as the process
    }
    catch (const std::exception& exception)
    {
        writeError(error, errorSize, exception.what());
        return nullptr;
    }
}

/// Calls the UDF. A VARSIZED result points into memory that is valid until the next call of this thread. Returns 0, or 1 with a message in
/// `error` if the UDF raised an exception.
extern "C" int
nes_udf_host_call(void* handle, NES::PythonUdfAbiValue* arguments, NES::PythonUdfAbiValue* result, char* error, const size_t errorSize)
{
    NES::UdfErrorHolder holder{};
    NES::activatePythonUdfArena(nullptr);
    if (static_cast<NES::JittedUdf*>(handle)->entry(arguments, result, &holder) != 0)
    {
        writeError(error, errorSize, {reinterpret_cast<const char*>(holder.errorPtr), holder.errorSize});
        return 1;
    }
    return 0;
}
