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
#include <string>
#include <utility>
#include <Configuration/EventTraceConfiguration.hpp>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/DumpMode.hpp>
#include <QueryEngineConfiguration.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <WorkerNetworkConfiguration.hpp>
#include <PythonUdfSettings.hpp>

namespace NES
{
struct WorkerConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    WorkerConfiguration() = delete;

    WorkerConfiguration(
        QueryEngineConfiguration queryEngine,
        QueryExecutionConfiguration defaultQueryExecution,
        WorkerNetworkConfiguration network,
        uint64_t totalMemoryInBytes,
        float unpooledMemoryFraction,
        uint64_t bufferAlignmentInBytes,
        uint64_t defaultMaxInflightBuffers,
        DumpMode::Options dumpQueryCompilationIR,
        bool dumpGraph,
        EventTraceConfiguration eventTrace,
        std::string pythonUdfVenv,
        uint64_t pythonUdfProcesses = 0,
        std::string pythonUdfProcessVenv = {},
        std::string pythonUdfProcessProtocol = "ARROW_IPC",
        std::string pythonUdfProcessCpus = {},
        std::string pythonUdfProcessNursery = {},
        std::string pythonUdfNumbaPython = {},
        bool pythonUdfCompileCache = true,
        uint64_t pythonUdfCompileCacheMegabytes = 4096,
        std::string pythonUdfCompileStatsPath = {},
        bool pythonUdfInlineCalls = true)
        : queryEngine(queryEngine)
        , defaultQueryExecution(defaultQueryExecution)
        , network(network)
        , totalMemoryInBytes(totalMemoryInBytes)
        , unpooledMemoryFraction(unpooledMemoryFraction)
        , bufferAlignmentInBytes(bufferAlignmentInBytes)
        , defaultMaxInflightBuffers(defaultMaxInflightBuffers)
        , dumpQueryCompilationIR(dumpQueryCompilationIR)
        , dumpGraph(dumpGraph)
        , eventTrace(std::move(eventTrace))
        , pythonUdfVenv(std::move(pythonUdfVenv))
        , pythonUdfProcesses(pythonUdfProcesses)
        , pythonUdfProcessVenv(std::move(pythonUdfProcessVenv))
        , pythonUdfProcessProtocol(std::move(pythonUdfProcessProtocol))
        , pythonUdfProcessCpus(std::move(pythonUdfProcessCpus))
        , pythonUdfProcessNursery(std::move(pythonUdfProcessNursery))
        , pythonUdfNumbaPython(std::move(pythonUdfNumbaPython))
        , pythonUdfCompileCache(pythonUdfCompileCache)
        , pythonUdfCompileCacheMegabytes(pythonUdfCompileCacheMegabytes)
        , pythonUdfCompileStatsPath(std::move(pythonUdfCompileStatsPath))
        , pythonUdfInlineCalls(pythonUdfInlineCalls)
    {
    }

    QueryEngineConfiguration queryEngine;
    QueryExecutionConfiguration defaultQueryExecution;
    WorkerNetworkConfiguration network;

    /// Total memory budget in bytes shared by the global buffer pool. The buffer manager splits it into an unpooled
    /// share (see unpooled_memory_fraction) and a pooled share; the pooled share is divided into operator buffers.
    uint64_t totalMemoryInBytes;

    /// Share (0.0-1.0) of total_memory_in_bytes reserved for unpooled (variable-sized) buffers, used by operator state
    /// (hash maps, paged vectors, var-sized data). On breach, the requesting query fails with CannotAllocateBuffer
    /// instead of the worker running out of physical memory.
    float unpooledMemoryFraction;

    /// Byte alignment of every pooled and unpooled buffer. Must be a power of two and at most the page size;
    /// the default is a cache line (64 B).
    uint64_t bufferAlignmentInBytes;

    /// Indicates how many buffers a single data source can allocate. This property controls the backpressure mechanism as a data source that can't allocate new records can't ingest more data.
    uint64_t defaultMaxInflightBuffers;

    DumpMode::Options dumpQueryCompilationIR;

    bool dumpGraph;

    EventTraceConfiguration eventTrace;

    /// Path to a `python -m venv` directory (created from the same CPython build the Python UDF bridge links against)
    /// whose site-packages is added to the embedded interpreter. Empty (the default) leaves the Python UDF bridges'
    /// embedded interpreters on system-local Python only. See docs/design/20260708_Scalar_UDF_Support.md, A7.
    std::string pythonUdfVenv;

    /// Number of Python processes that serve each OUT_OF_PROCESS UDF operator; 0 starts one per worker thread.
    uint64_t pythonUdfProcesses;

    /// Venv whose python runs OUT_OF_PROCESS UDFs; empty uses pythonUdfVenv.
    std::string pythonUdfProcessVenv;

    /// How the worker and the processes of OUT_OF_PROCESS UDFs exchange batches: ARROW_IPC or RAW_BUFFERS.
    std::string pythonUdfProcessProtocol;

    /// CPUs for the processes of OUT_OF_PROCESS UDFs as a CPU list, e.g. "16-23": each process is pinned to one of them, in turn.
    /// Empty leaves the processes on all CPUs of the worker.
    std::string pythonUdfProcessCpus;

    /// Size of the allocation nursery of PyPy in the processes of OUT_OF_PROCESS UDFs, e.g. "1M". Empty keeps the default of PyPy,
    /// which is 4 MB. A process writes through its nursery again and again, so the nurseries of all processes that share a level 3
    /// cache must fit in that cache. If they do not fit, each process becomes up to three times slower. CPython ignores the value.
    std::string pythonUdfProcessNursery;

    /// The Python executable of an environment with Numba, for INLINE UDFs with COMPILER NUMBA.
    std::string pythonUdfNumbaPython;

    /// Whether the compiled INLINE UDFs are kept on disk, and how much of them.
    bool pythonUdfCompileCache;
    uint64_t pythonUdfCompileCacheMegabytes;
    /// File for the statistics of each Codon compile (JSON lines); empty for none.
    std::string pythonUdfCompileStatsPath;

    /// Whether scalar INLINE UDFs may be inlined into the pipeline; false only for measurements.
    bool pythonUdfInlineCalls;

    /// The options of python_udf for the code that runs and compiles the UDFs.
    [[nodiscard]] PythonUdfSettings getPythonUdfSettings() const;

    static WorkerConfiguration fromConfig(const InstantiatedConfig& config);
};
}
