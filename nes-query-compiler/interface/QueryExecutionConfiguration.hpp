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
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/ExecutionMode.hpp>

namespace NES
{

/// How a worker compiles and runs the pipelines of its queries. The parameters of single operators (e.g. the size of a window's
/// hash map) are not here: the physical plan carries them (OperatorConfiguration).
struct QueryExecutionConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    QueryExecutionConfiguration() = delete;

    QueryExecutionConfiguration(ExecutionMode executionMode, bool nautilusInlining, uint64_t operatorBufferSize)
        : executionMode(executionMode), nautilusInlining(nautilusInlining), operatorBufferSize(operatorBufferSize)
    {
    }

    ExecutionMode executionMode;
    bool nautilusInlining;
    /// The size of the worker's tuple buffers, which the pipelines read and write.
    uint64_t operatorBufferSize;

    static QueryExecutionConfiguration fromConfig(const InstantiatedConfig& config);
};

}
