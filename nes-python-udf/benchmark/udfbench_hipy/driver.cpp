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

/// Calls a HiPy UDF, compiled ahead of time through LingoDB's lowering (lower.sh), in a loop over rows held in memory,
/// as nes-python-udf-runner does for Codon and Numba. No query, no table scan, no result column.
///
/// The UDF object exports nes_hipy_entry(const void* arguments, void* result): 16 bytes per argument (a LingoDB VarLen32,
/// an int64 or a double) and the UDF's return value as LingoDB lowers it. The driver links LingoDB's runtime (string
/// functions, TryExcept) and runs the loop as a LingoDB scheduler task with an ExecutionContext on one worker, as a query
/// does, without attaching CPython.
///
/// Per row and round: VarLen32 from pointer and size of each text field (TRANSIENT, as for a scanned column), the call,
/// the result copied into a byte buffer (text) or added to a checksum, and the result string released (refcount).
/// Round 0 writes the results (OUT); rounds 1..R are timed, and more rounds (at most 10000) until the timed rounds take
/// MIN_SECONDS (environment, default 0.2) together, for UDFs with few rows.
///
/// Usage: driver ARGS.tsv KINDS RETURN ROUNDS OUT
///   KINDS: one of s (text), i (int64), f (double) per argument; RETURN: s (nullable text), i / f ({i1 null, value}),
///   I / F (int64 / double, not nullable).
///   ARGS.tsv: one row per line, fields separated by tabs, escapes \\ \t \n \r.
/// Prints one JSON line.

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iostream>
#include <string>
#include <vector>

#include "lingodb/runtime/ExecutionContext.h"
#include "lingodb/runtime/Session.h"
#include "lingodb/runtime/helpers.h"
#include "lingodb/scheduler/Scheduler.h"
#include "lingodb/scheduler/Task.h"

extern "C" void nes_hipy_entry(const void* arguments, void* result);

namespace
{
using lingodb::runtime::StorageClass;
using lingodb::runtime::VarLen32;

struct alignas(16) Slot
{
    unsigned char bytes[16];
};

struct NullableInt
{
    bool isNull;
    int64_t value;
};

struct NullableDouble
{
    bool isNull;
    double value;
};

std::string unescape(const std::string& field)
{
    std::string out;
    for (size_t i = 0; i < field.size(); ++i)
    {
        if (field[i] == '\\' && i + 1 < field.size())
        {
            const char c = field[++i];
            out += c == 't' ? '\t' : c == 'n' ? '\n' : c == 'r' ? '\r' : c;
        }
        else
        {
            out += field[i];
        }
    }
    return out;
}

std::string escape(const std::string& text)
{
    std::string out;
    for (const char c : text)
    {
        out += c == '\\' ? std::string("\\\\") : c == '\t' ? std::string("\\t") : c == '\n' ? std::string("\\n")
            : c == '\r' ? std::string("\\r") : std::string(1, c);
    }
    return out;
}

double now()
{
    return std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

struct Job
{
    std::string kinds;
    char returns;
    int rounds;
    std::string out;
    std::vector<std::vector<std::string>> texts; /// per row, per argument
    std::vector<std::vector<Slot>> scalars; /// per row, per argument (int64 / double bits)
    std::vector<double> seconds;
    uint64_t checksum = 0;
};

void run(Job& job)
{
    const size_t rows = job.texts.size();
    const size_t count = job.kinds.size();
    std::vector<Slot> arguments(count);
    alignas(16) unsigned char result[32];
    std::string buffer;
    FILE* output = std::fopen(job.out.c_str(), "w");
    const char* minimum = std::getenv("MIN_SECONDS");
    const double minSeconds = minimum ? std::strtod(minimum, nullptr) : 0.2;
    double timed = 0;
    for (int round = 0; round <= job.rounds || (timed < minSeconds && round <= 10000); ++round)
    {
        const double started = now();
        for (size_t row = 0; row < rows; ++row)
        {
            for (size_t a = 0; a < count; ++a)
            {
                if (job.kinds[a] == 's')
                {
                    const auto& text = job.texts[row][a];
                    VarLen32 value(reinterpret_cast<const uint8_t*>(text.data()), text.size(), StorageClass::TRANSIENT);
                    std::memcpy(arguments[a].bytes, &value, sizeof(value));
                }
                else
                {
                    arguments[a] = job.scalars[row][a];
                }
            }
            nes_hipy_entry(arguments.data(), result);
            if (job.returns == 's')
            {
                VarLen32 value;
                std::memcpy(&value, result, sizeof(value));
                if (value.isInvalid())
                {
                    job.checksum += 1;
                    if (round == 0)
                    {
                        std::fputs("\\N\n", output);
                    }
                }
                else
                {
                    buffer.assign(value.data(), value.getLen());
                    job.checksum += buffer.size() + static_cast<unsigned char>(buffer.empty() ? 0 : buffer[0]);
                    if (round == 0)
                    {
                        std::fprintf(output, "%s\n", escape(buffer).c_str());
                    }
                    VarLen32::decRefCount(value);
                }
            }
            else if (job.returns == 'i')
            {
                NullableInt value;
                std::memcpy(&value, result, sizeof(value));
                job.checksum += value.isNull ? 1 : static_cast<uint64_t>(value.value);
                if (round == 0)
                {
                    value.isNull ? std::fputs("\\N\n", output) : std::fprintf(output, "%lld\n", static_cast<long long>(value.value));
                }
            }
            else if (job.returns == 'I' || job.returns == 'F')
            {
                uint64_t bits;
                std::memcpy(&bits, result, sizeof(bits));
                job.checksum += bits;
                if (round == 0)
                {
                    int64_t integer;
                    double real;
                    std::memcpy(&integer, result, sizeof(integer));
                    std::memcpy(&real, result, sizeof(real));
                    job.returns == 'I' ? std::fprintf(output, "%lld\n", static_cast<long long>(integer))
                                       : std::fprintf(output, "%.17g\n", real);
                }
            }
            else
            {
                NullableDouble value;
                std::memcpy(&value, result, sizeof(value));
                uint64_t bits;
                std::memcpy(&bits, &value.value, sizeof(bits));
                job.checksum += value.isNull ? 1 : bits;
                if (round == 0)
                {
                    value.isNull ? std::fputs("\\N\n", output) : std::fprintf(output, "%.17g\n", value.value);
                }
            }
        }
        job.seconds.push_back(now() - started);
        timed += round > 0 ? job.seconds.back() : 0;
    }
    std::fclose(output);
}

/// Not TaskWithContext: its setup attaches the worker to CPython, which an ahead-of-time HiPy UDF without fallback never uses.
class LoopTask : public lingodb::scheduler::Task
{
    lingodb::runtime::ExecutionContext& context;
    Job& job;

public:
    LoopTask(lingodb::runtime::ExecutionContext& context, Job& job) : context(context), job(job) { }
    void setup() override { lingodb::runtime::setCurrentExecutionContext(&context); }
    void teardown() override { lingodb::runtime::setCurrentExecutionContext(nullptr); }
    bool allocateWork() override { return !workExhausted.exchange(true); }
    void performWork() override { run(job); }
};
}

int main(int argc, char** argv)
{
    if (argc != 6)
    {
        std::cerr << "usage: driver ARGS.tsv KINDS RETURN ROUNDS OUT\n";
        return 2;
    }
    Job job{.kinds = argv[2], .returns = argv[3][0], .rounds = std::stoi(argv[4]), .out = argv[5]};
    std::ifstream input(argv[1], std::ios::binary);
    std::string line;
    while (std::getline(input, line))
    {
        std::vector<std::string> fields;
        size_t start = 0;
        for (size_t end; (end = line.find('\t', start)) != std::string::npos; start = end + 1)
        {
            fields.push_back(unescape(line.substr(start, end - start)));
        }
        fields.push_back(unescape(line.substr(start)));
        std::vector<Slot> scalars(job.kinds.size());
        for (size_t a = 0; a < job.kinds.size(); ++a)
        {
            std::memset(scalars[a].bytes, 0, sizeof(Slot));
            if (job.kinds[a] == 'i')
            {
                const int64_t v = std::stoll(fields.at(a));
                std::memcpy(scalars[a].bytes, &v, sizeof(v));
            }
            else if (job.kinds[a] == 'f')
            {
                const double v = std::strtod(fields.at(a).c_str(), nullptr);
                std::memcpy(scalars[a].bytes, &v, sizeof(v));
            }
        }
        job.texts.push_back(std::move(fields));
        job.scalars.push_back(std::move(scalars));
    }
    auto session = lingodb::runtime::Session::createSession();
    auto scheduler = lingodb::scheduler::startScheduler(1);
    auto context = session->createExecutionContext();
    lingodb::scheduler::awaitEntryTask(std::make_unique<LoopTask>(*context, job));
    const size_t rows = job.texts.size();
    double best = 1e300;
    for (size_t r = 1; r < job.seconds.size(); ++r)
    {
        best = std::min(best, job.seconds[r]);
    }
    std::printf("{\"rows\": %zu, \"rounds\": %zu, \"first_ns_per_row\": %.1f, \"best_ns_per_row\": %.1f, \"checksum\": %llu, "
                "\"round_seconds\": [",
                rows, job.seconds.size() - 1, job.seconds[0] * 1e9 / rows, best * 1e9 / rows, static_cast<unsigned long long>(job.checksum));
    for (size_t r = 0; r < std::min<size_t>(job.seconds.size(), 8); ++r)
    {
        std::printf("%s%.6f", r ? ", " : "", job.seconds[r]);
    }
    std::printf("]}\n");
    return 0;
}
