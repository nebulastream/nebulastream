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

#include <Configuration/WorkerConfiguration.hpp>

#include <algorithm>
#include <bit>
#include <cstdint>
#include <expected>
#include <string>
#include <string_view>
#include <variant>
#include <Configuration/EventTraceConfiguration.hpp>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/DumpMode.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <CpuPinning.hpp>
#include <ErrorHandling.hpp>
#include <QueryEngineConfiguration.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <WorkerNetworkConfiguration.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<uint64_t> TOTAL_MEMORY_IN_BYTES{
    Identifier::parse("total_memory_in_bytes"),
    "Total memory budget in bytes for the global buffer pool (pooled + unpooled).",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t>)
            .and_then(
                [](const uint64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (value == 0)
                    {
                        return std::unexpected{InvalidConfigParameter("total_memory_in_bytes must not be zero")};
                    }
                    return value;
                });
    },
    uint64_t{268435456}};

const ConfigField<float> UNPOOLED_MEMORY_FRACTION{
    Identifier::parse("unpooled_memory_fraction"),
    "Fraction (0.0-1.0) of total memory reserved for unpooled buffers.",
    [](const ConfigLiteral& literal)
    {
        return tryGetDoubleOrInt(literal, expectedType<double>())
            .and_then(
                [](const double value) -> std::expected<float, Exception>
                {
                    if (value < 0.0 || value > 1.0)
                    {
                        return std::unexpected{InvalidConfigParameter("Value {} out of range [0, 1]", value)};
                    }
                    return static_cast<float>(value);
                });
    },
    0.5F};

const ConfigField<uint64_t> BUFFER_ALIGNMENT_IN_BYTES{
    Identifier::parse("buffer_alignment_in_bytes"),
    "Byte alignment of every buffer (power of two, <= page size).",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t>)
            .and_then(
                [](const uint64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (!std::has_single_bit(value))
                    {
                        return std::unexpected{InvalidConfigParameter("Buffer alignment must be a power of two, but was: {}", value)};
                    }
                    return value;
                });
    },
    uint64_t{64}};

const ConfigField<uint64_t> DEFAULT_MAX_INFLIGHT_BUFFERS{
    Identifier::parse("default_max_inflight_buffers"),
    "Number of buffers a source can have inflight before blocking. May be overwritten by a source-specific configuration (see "
    "SourceDescriptor).",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    uint64_t{64}};

const ConfigField<DumpMode::Options> DUMP_COMPILATION_RESULT{
    Identifier::parse("dump_compilation_result"),
    fmt::format("If and where to dump query compilation results: {}", enumPipeList<DumpMode::Options>()),
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<DumpMode::Options, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<DumpMode::Options>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{
                        InvalidConfigParameter("Invalid dump mode, must be one of {}: {}", enumPipeList<DumpMode::Options>(), value)};
                });
    },
    DumpMode::Options::NONE,
    "NONE"};

const ConfigField<bool> DUMP_GRAPH{Identifier::parse("dump_graph"), "If to dump graph of the compilation results", false};

const ConfigField<std::string> PYTHON_UDF_VENV{
    Identifier::parse("venv"),
    "Path to a `python -m venv` directory (created from the same CPython build the Python UDF bridge "
    "links against) whose site-packages is added to the embedded interpreter. Default: system-local Python only",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<uint64_t> PYTHON_UDF_PROCESSES{
    Identifier::parse("processes"),
    "Number of Python processes that serve each OUT_OF_PROCESS UDF operator, each of them with a GIL of its own. 0 (the default) starts "
    "one per worker thread",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    uint64_t{0}};

const ConfigField<std::string> PYTHON_UDF_PROCESS_VENV{
    Identifier::parse("process_venv"),
    "Path to a venv whose python runs OUT_OF_PROCESS UDFs, for example a PyPy one, which needs process_protocol RAW_BUFFERS. Default: "
    "the python of venv",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<std::string> PYTHON_UDF_PROCESS_PROTOCOL{
    Identifier::parse("process_protocol"),
    "How the worker and the processes of OUT_OF_PROCESS UDFs exchange batches: over a socket as Arrow IPC streams, read with pyarrow "
    "(ARROW_IPC), or as the raw Arrow buffers of the columns, read in plain Python on any interpreter, PyPy included (RAW_BUFFERS), or as "
    "raw buffers in ring buffers in shared memory (SHARED_MEMORY), or without copying them, as the buffer pool then is shared memory the "
    "processes read and write in place (SHARED_MEMORY_ZERO_COPY): [ARROW_IPC|RAW_BUFFERS|SHARED_MEMORY|SHARED_MEMORY_ZERO_COPY]",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (value == "ARROW_IPC" || value == "RAW_BUFFERS" || value == "SHARED_MEMORY" || value == "SHARED_MEMORY_ZERO_COPY")
                    {
                        return value;
                    }
                    return std::unexpected{InvalidConfigParameter(
                        "Invalid process_protocol, must be ARROW_IPC, RAW_BUFFERS, SHARED_MEMORY or SHARED_MEMORY_ZERO_COPY: {}", value)};
                });
    },
    std::string{"ARROW_IPC"},
    "ARROW_IPC"};

const ConfigField<std::string> PYTHON_UDF_PROCESS_CPUS{
    Identifier::parse("process_cpus"),
    "CPUs for the processes of OUT_OF_PROCESS UDFs, e.g. 16-23. Each process is pinned to one of them, in turn, so more processes than "
    "CPUs share them. Keep them apart from query_engine.performance_cpus and their hyperthread siblings. Default: the processes run on "
    "all CPUs of the worker",
    [](const ConfigLiteral& literal)
    {
        /// A list of a single CPU, e.g. 8, arrives as a number
        const auto list = std::holds_alternative<int64_t>(literal) ? ConfigLiteral{std::to_string(std::get<int64_t>(literal))} : literal;
        return tryGetOr<std::string>(list, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (CpuPinning::parseCpuList(value))
                    {
                        return value;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid process_cpus, expected a CPU list, e.g. 0-7,16: {}", value)};
                });
    },
    std::string{},
    "all CPUs of the worker"};

const ConfigField<std::string> PYTHON_UDF_PROCESS_NURSERY{
    Identifier::parse("process_nursery"),
    "Size of the allocation nursery of PyPy in the processes of OUT_OF_PROCESS UDFs, e.g. 1M or 512K. The worker passes it to the "
    "processes as PYPY_GC_NURSERY. The nurseries of all processes that share a level 3 cache must fit in that cache: with the default "
    "of 4 MB and one process on each hardware thread, a process was three times slower than with 1M. A small nursery costs a cheap UDF "
    "up to 18%. CPython ignores the value. Default: the default of PyPy",
    [](const ConfigLiteral& literal)
    {
        /// A size in bytes arrives as a number
        const auto size = std::holds_alternative<int64_t>(literal) ? ConfigLiteral{std::to_string(std::get<int64_t>(literal))} : literal;
        return tryGetOr<std::string>(size, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    /// Digits, then at most one of K, M and G, then at most one B
                    auto rest = std::string_view{value};
                    const auto digits = std::min(rest.find_first_not_of("0123456789"), rest.size());
                    rest.remove_prefix(digits);
                    if (!rest.empty() && std::string_view{"KMG"}.contains(rest.front()))
                    {
                        rest.remove_prefix(1);
                    }
                    if (rest == "B")
                    {
                        rest.remove_prefix(1);
                    }
                    if (value.empty() || (digits > 0 && rest.empty()))
                    {
                        return value;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid process_nursery, expected a size, e.g. 1M or 512K: {}", value)};
                });
    },
    std::string{},
    "the default of PyPy"};

const ConfigField<std::string> PYTHON_UDF_NUMBA_PYTHON{
    Identifier::parse("numba_python"),
    "The Python executable of an environment with Numba, which INLINE UDFs with COMPILER NUMBA need. Default: none",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<bool> PYTHON_UDF_COMPILE_CACHE{
    Identifier::parse("compile_cache"),
    "Keep compiled INLINE UDFs in $XDG_CACHE_HOME/nebulastream/udf-cache (or ~/.cache/nebulastream/udf-cache) and reuse them while their "
    "source and the modules they import are unchanged",
    true};

const ConfigField<uint64_t> PYTHON_UDF_COMPILE_CACHE_MEGABYTES{
    Identifier::parse("compile_cache_megabytes"),
    "Size limit of the compile cache in MB. The least recently used UDFs are removed first",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    uint64_t{4096}};

const ConfigField<std::string> PYTHON_UDF_COMPILE_STATS_PATH{
    Identifier::parse("compile_stats_path"),
    "A file that each compile of an INLINE Codon UDF appends its statistics to, as one JSON line: the time of each phase, the size of "
    "the module after each step and the state of the compiler. For measurements. Default: none",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<bool> PYTHON_UDF_INLINE_CALLS{
    Identifier::parse("inline_calls"),
    "Let the compiler inline the code of scalar INLINE UDFs into the pipeline. Only for measurements: with false, the pipeline calls the "
    "same compiled code as a function, which shows what inlining gains",
    true};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> WorkerConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("worker"),
        QueryEngineConfiguration::getConfigSchema(),
        QueryExecutionConfiguration::getConfigSchema(),
        WorkerNetworkConfiguration::getConfigSchema(),
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT_IN_BYTES,
        DEFAULT_MAX_INFLIGHT_BUFFERS,
        DUMP_COMPILATION_RESULT,
        DUMP_GRAPH,
        createConfigSchema(
            Identifier::parse("python_udf"),
            PYTHON_UDF_VENV,
            PYTHON_UDF_PROCESSES,
            PYTHON_UDF_PROCESS_VENV,
            PYTHON_UDF_PROCESS_PROTOCOL,
            PYTHON_UDF_PROCESS_CPUS,
            PYTHON_UDF_PROCESS_NURSERY,
            PYTHON_UDF_NUMBA_PYTHON,
            PYTHON_UDF_COMPILE_CACHE,
            PYTHON_UDF_COMPILE_CACHE_MEGABYTES,
            PYTHON_UDF_COMPILE_STATS_PATH,
            PYTHON_UDF_INLINE_CALLS),
        EventTraceConfiguration::getConfigSchema());
}

WorkerConfiguration WorkerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        QueryEngineConfiguration::fromConfig(config),
        QueryExecutionConfiguration::fromConfig(config),
        WorkerNetworkConfiguration::fromConfig(config),
        config.get(TOTAL_MEMORY_IN_BYTES),
        config.get(UNPOOLED_MEMORY_FRACTION),
        config.get(BUFFER_ALIGNMENT_IN_BYTES),
        config.get(DEFAULT_MAX_INFLIGHT_BUFFERS),
        config.get(DUMP_COMPILATION_RESULT),
        config.get(DUMP_GRAPH),
        EventTraceConfiguration::fromConfig(config),
        config.get(PYTHON_UDF_VENV),
        config.get(PYTHON_UDF_PROCESSES),
        config.get(PYTHON_UDF_PROCESS_VENV),
        config.get(PYTHON_UDF_PROCESS_PROTOCOL),
        config.get(PYTHON_UDF_PROCESS_CPUS),
        config.get(PYTHON_UDF_PROCESS_NURSERY),
        config.get(PYTHON_UDF_NUMBA_PYTHON),
        config.get(PYTHON_UDF_COMPILE_CACHE),
        config.get(PYTHON_UDF_COMPILE_CACHE_MEGABYTES),
        config.get(PYTHON_UDF_COMPILE_STATS_PATH),
        config.get(PYTHON_UDF_INLINE_CALLS)};
}

PythonUdfSettings WorkerConfiguration::getPythonUdfSettings() const
{
    return {
        .venv = pythonUdfVenv,
        .processes = pythonUdfProcesses != 0 ? pythonUdfProcesses : queryEngine.numberOfWorkerThreads,
        .processVenv = pythonUdfProcessVenv,
        .processProtocol = pythonUdfProcessProtocol,
        .processCpus = pythonUdfProcessCpus,
        .numbaPython = pythonUdfNumbaPython,
        .compileCache = pythonUdfCompileCache,
        .compileCacheMegabytes = pythonUdfCompileCacheMegabytes,
        .compileStatsPath = pythonUdfCompileStatsPath,
        .inlineCalls = pythonUdfInlineCalls};
}
}
