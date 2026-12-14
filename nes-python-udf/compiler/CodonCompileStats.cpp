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

#include <CodonCompileStats.hpp>
#include <sys/resource.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <fstream>
#include <ios>
#include <iterator>
#include <mutex>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <Util/Logger/Logger.hpp>
#include <fmt/format.h>
#include <PythonUdfSettings.hpp>

namespace NES
{

namespace
{
std::string jsonString(const std::string_view text)
{
    std::string out = "\"";
    for (const char c : text)
    {
        switch (c)
        {
            case '"':
                out += "\\\"";
                break;
            case '\\':
                out += "\\\\";
                break;
            case '\n':
                out += "\\n";
                break;
            case '\r':
                out += "\\r";
                break;
            case '\t':
                out += "\\t";
                break;
            default:
                if (static_cast<unsigned char>(c) < 0x20)
                {
                    out += fmt::format("\\u{:04x}", static_cast<unsigned char>(c));
                }
                else
                {
                    out += c;
                }
        }
    }
    return out + "\"";
}
}

void CodonCompileStats::addPhase(std::string name, const double milliseconds)
{
    phases.emplace_back(std::move(name), milliseconds);
}

double CodonCompileStats::phaseMilliseconds(const std::string_view name) const
{
    double sum = 0;
    for (const auto& [phase, milliseconds] : phases)
    {
        if (phase == name)
        {
            sum += milliseconds;
        }
    }
    return sum;
}

double CodonCompileStats::unlistedMilliseconds() const
{
    double listed = 0;
    for (const auto& [phase, milliseconds] : phases)
    {
        listed += milliseconds;
    }
    return std::max(0.0, totalMilliseconds - listed);
}

std::string CodonCompileStats::toJson() const
{
    std::string out = fmt::format(
        R"({{"symbol": {}, "process_index": {}, "cache_hit": {}, "python_compat": {}, "total_ms": {:.3f}, "mutex_wait_ms": {:.3f}, )",
        jsonString(symbol),
        processIndex,
        cacheHit,
        pythonCompat,
        totalMilliseconds,
        mutexWaitMilliseconds);
    out += R"("phases_ms": {)";
    for (size_t i = 0; i < phases.size(); ++i)
    {
        out += fmt::format("{}{}: {:.3f}", i == 0 ? "" : ", ", jsonString(phases[i].first), phases[i].second);
    }
    out += fmt::format(R"(}}, "unlisted_ms": {:.3f}, "module_sizes": [)", unlistedMilliseconds());
    for (size_t i = 0; i < moduleSizes.size(); ++i)
    {
        out += fmt::format(
            R"({}{{"stage": {}, "functions": {}, "instructions": {}}})",
            i == 0 ? "" : ", ",
            jsonString(moduleSizes[i].stage),
            moduleSizes[i].functions,
            moduleSizes[i].instructions);
    }
    out += fmt::format(
        R"(], "codon_ir_nodes": {}, "base_bitcode_bytes": {}, "base_cells": {}, "needed_base_cells": {}, "modules_added_to_base": [)",
        codonIrNodes,
        baseBitcodeBytes,
        baseCells,
        neededBaseCells);
    for (size_t i = 0; i < modulesAddedToBase.size(); ++i)
    {
        out += (i == 0 ? "" : ", ") + jsonString(modulesAddedToBase[i]);
    }
    out += R"(], "probes": {)";
    for (size_t i = 0; i < probes.size(); ++i)
    {
        out += fmt::format("{}{}: {:.3f}", i == 0 ? "" : ", ", jsonString(probes[i].first), probes[i].second);
    }
    out += "}, ";
    out += fmt::format(
        R"("pipeline_bitcode_bytes": {}, "interpreter_bitcode_bytes": {}, "cache_key": {}, "debug_source": {}}})",
        pipelineBitcodeBytes,
        interpreterBitcodeBytes,
        jsonString(cacheKey),
        jsonString(debugSource));
    return out;
}

long CodonPhaseClock::minorFaults()
{
    rusage usage{};
    getrusage(RUSAGE_SELF, &usage);
    return usage.ru_minflt;
}

void CodonPhaseClock::mark(std::string name)
{
    const auto faults = minorFaults();
    stats.probes.emplace_back("faults: " + name, faults - lastFaults);
    lastFaults = faults;
    const auto now = std::chrono::steady_clock::now();
    stats.addPhase(std::move(name), std::chrono::duration<double, std::milli>(now - last).count());
    last = now;
}

void reportCodonCompileStats(const CodonCompileStats& stats)
{
    if (stats.cacheHit)
    {
        fmt::print(
            stderr,
            "[PythonUDF] Loaded '{}' from the Codon compile cache in {:.3f} ms (entry {})\n",
            stats.symbol,
            stats.totalMilliseconds,
            stats.cacheKey);
    }
    else
    {
        /// The phases above 5 % of the total, so that the line stays short; the file has all of them.
        std::string largest;
        for (const auto& [phase, milliseconds] : stats.phases)
        {
            if (milliseconds >= stats.totalMilliseconds / 20)
            {
                largest += fmt::format("{}{} {:.0f} ms", largest.empty() ? "" : ", ", phase, milliseconds);
            }
        }
        fmt::print(
            stderr,
            "[PythonUDF] Compiled '{}' with Codon in {:.3f} ms (UDF {} of the process; {}; debug source: '{}')\n",
            stats.symbol,
            stats.totalMilliseconds,
            stats.processIndex,
            largest,
            stats.debugSource);
    }
    const auto path = getPythonUdfSettings().compileStatsPath;
    if (path.empty())
    {
        return;
    }
    static std::mutex fileMutex;
    const std::scoped_lock lock{fileMutex};
    std::ofstream file{path, std::ios::app};
    file << stats.toJson() << '\n';
    if (!file)
    {
        NES_WARNING("Could not write the Codon compile statistics to {}", path);
    }
}

}
