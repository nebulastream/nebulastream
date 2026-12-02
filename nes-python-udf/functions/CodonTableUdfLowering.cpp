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

#include <CodonTableUdfLowering.hpp>

#include <atomic>
#include <cstdint>
#include <vector>

#include <fmt/format.h>

#include <PythonPhysicalFunction.hpp>
#include <PythonUdfCompiler.hpp>
#include <TableUdfLoweringRegistry.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

TableUdfLoweringRegistryReturnType CodonTableUdfLowering::createCodon(TableUdfLoweringRegistryArguments arguments)
{
    const auto& udf = arguments.udf;
    /// A UDF from the catalog was compiled when it was registered (CodonUdfCompiler); a UDF defined otherwise is compiled here,
    /// in the same way: the entry point takes every argument as nullable.
    if (const auto& compiled = udf.getCompiled())
    {
        return createPythonTableUdfExecutable(*compiled);
    }
    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables)
    static std::atomic_uint64_t nextLoweredTableUdfId = 0;
    auto argumentTypes = udf.getArgTypes();
    std::vector<bool> bodyNullable;
    for (auto& type : argumentTypes)
    {
        bodyNullable.push_back(type.nullable);
        type.nullable = true;
    }
    const auto source = udf.getSource().has_value() ? *udf.getSource() : codonUdfSource(udf, argumentTypes);
    const auto compiled = compilePythonTableUdf(
        fmt::format("__nes_python_table_udf_lowered_{}", nextLoweredTableUdfId.fetch_add(1)),
        source.parameterNames,
        source.body,
        argumentTypes,
        udf.getReturnColumns(),
        withImportPaths(udf.getModulePaths(), arguments.importPaths),
        udf.getBytesArguments(),
        bodyNullable,
        udf.getPythonCompat());
    return createPythonTableUdfExecutable(compiled);
}

}
