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

#include <functional>
#include <memory>
#include <string>
#include <vector>
#include <Util/RuntimeRegistry.hpp>
#include <UDFPhysicalOperator.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{

using TableUdfLoweringRegistryReturnType = std::shared_ptr<TableUdfExecutable>;

struct TableUdfLoweringRegistryArguments
{
    /// A table-valued UDF (RETURNS TABLE).
    UdfDescriptor udf;
    /// The query's python_udf_import_paths.
    std::vector<std::string> importPaths;
};

using TableUdfLoweringFn = std::function<TableUdfLoweringRegistryReturnType(TableUdfLoweringRegistryArguments)>;

/// Provides the executable of a table-valued UDF for UDFPhysicalOperator, keyed by the compiler that executes it: Codon comes
/// with nes-python-udf. A backend that is missing from the registry was not part of this build.
class TableUdfLoweringRegistry
    : public RuntimeRegistry<TableUdfLoweringRegistry, std::string, TableUdfLoweringFn, /*CaseSensitive*/ false>
{
public:
    static TableUdfLoweringRegistry& instance();
};

}
