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

namespace NES
{

/// The settings of the machine for Python UDFs (worker.python_udf.*), as opposed to the options of a UDF (CREATE FUNCTION ... SET).
/// There is one set per process, as the embedded interpreter, the compilers and the compile cache also exist once per process: a worker
/// sets it when it starts, and a frontend before it registers UDFs, because it compiles INLINE UDFs. With several workers in a process,
/// the settings of the last one apply to all.
struct PythonUdfSettings
{
    /// A venv whose packages the embedded interpreter sees.
    std::string venv;
    /// The Python processes of each OUT_OF_PROCESS UDF operator.
    uint64_t processes = 1;
    /// The venv whose python runs them; empty uses `venv`, without one python3 on the PATH.
    std::string processVenv;
    /// The name of a UdfProcessProtocol.
    std::string processProtocol = "ARROW_IPC";
    /// The CPUs the processes are pinned to, in turn; empty for all CPUs of the worker.
    std::string processCpus;
    /// The Python executable of an environment with Numba, for COMPILER NUMBA.
    std::string numbaPython;
    /// Whether compiled INLINE UDFs are kept on disk, and how much of them.
    bool compileCache = true;
    uint64_t compileCacheMegabytes = 4096;
    /// A file that each compile of an INLINE Codon UDF appends its statistics to, as one JSON line (CodonCompileStats); empty for none.
    std::string compileStatsPath;
    /// Whether a scalar INLINE UDF may be inlined into the pipeline (false only for measurements).
    bool inlineCalls = true;

    bool operator==(const PythonUdfSettings&) const = default;
};

void setPythonUdfSettings(PythonUdfSettings settings);
[[nodiscard]] PythonUdfSettings getPythonUdfSettings();

}
