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

#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace NES
{

/// The LLVM functions with a body and their instructions after one step of a Codon compile.
struct CodonModuleSize
{
    std::string stage;
    uint64_t functions = 0;
    uint64_t instructions = 0;

    bool operator==(const CodonModuleSize&) const = default;
};

/// The statistics of one compile of an INLINE Codon UDF: what NES did, how long each phase took, and how large the module was after
/// each step. The phases are in order and do not overlap, so their sum and `unlistedMilliseconds()` give `totalMilliseconds`.
/// A compile that loads the UDF from the compile cache has the phase "cache load" only.
struct CodonCompileStats
{
    /// The symbol of the UDF's entry point.
    std::string symbol;
    /// 1 for the first INLINE Codon UDF that the process compiles or loads, 2 for the second, and so on. The order matters: the first
    /// UDF loads the stdlib, and the modules that a UDF imports go into the base state for the later ones.
    uint64_t processIndex = 0;
    bool cacheHit = false;
    bool pythonCompat = false;
    double mutexWaitMilliseconds = 0;
    double totalMilliseconds = 0;
    std::vector<std::pair<std::string, double>> phases;
    std::vector<CodonModuleSize> moduleSizes;
    /// The Codon IR nodes of the compiler when the UDF's LLVM module is emitted: the base state and the UDF.
    uint64_t codonIrNodes = 0;
    /// The bitcode of the base state that the UDF links, and its cells (the stdlib and the imports of earlier UDFs).
    uint64_t baseBitcodeBytes = 0;
    uint64_t baseCells = 0;
    uint64_t neededBaseCells = 0;
    /// The modules that this compile added to the base state, e.g. numpy.
    std::vector<std::string> modulesAddedToBase;
    uint64_t pipelineBitcodeBytes = 0;
    uint64_t interpreterBitcodeBytes = 0;
    std::string cacheKey;
    /// The generated source, which the debug information refers to.
    std::string debugSource;
    /// WIP (E190): counters and sub-timers to explain the phases.
    std::vector<std::pair<std::string, double>> probes;

    void addPhase(std::string name, double milliseconds);
    /// The time of the phase, 0 if the compile did not have it.
    [[nodiscard]] double phaseMilliseconds(std::string_view name) const;
    [[nodiscard]] double unlistedMilliseconds() const;
    /// One JSON object without line breaks.
    [[nodiscard]] std::string toJson() const;
};

/// Records consecutive phases: each `mark` adds the time since the previous mark (or the construction) as a phase.
class CodonPhaseClock
{
public:
    explicit CodonPhaseClock(CodonCompileStats& stats) : stats(stats), last(std::chrono::steady_clock::now()), lastFaults(minorFaults()) { }
    /// WIP (E190): minor page faults of the process so far.
    static long minorFaults();

    void mark(std::string name);
    /// WIP (E190): restarts the clock without a phase, after a probe.
    void skip()
    {
        last = std::chrono::steady_clock::now();
        lastFaults = minorFaults();
    }

private:
    CodonCompileStats& stats;
    std::chrono::steady_clock::time_point last;
    long lastFaults;
};

/// Prints one line of the statistics to stderr and, if worker.python_udf.compile_stats_path is set, appends them to that file as one
/// JSON line. A file that cannot be written gives a warning, not an error: the statistics are for measurements.
void reportCodonCompileStats(const CodonCompileStats& stats);

}
