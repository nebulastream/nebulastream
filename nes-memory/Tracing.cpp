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

#include <Util/Tracing.hpp>

#include <atomic>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <tuple>
#include <utility>
#include <vector>
#include <fmt/chrono.h>
#include <fmt/format.h>

namespace NES::Tracing
{

namespace
{
std::atomic<bool> enabled{false};
std::string host;

void buildAndAppend(TupleBuffer& buffer, std::string_view tag)
{
    auto now =  std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    auto trace = buffer.getTrace();
    trace.push_back(fmt::format("{}|{}|{}", host, tag, now));
    buffer.setTrace(std::move(trace));
}


std::tuple<std::string_view, std::string_view, std::chrono::time_point<std::chrono::system_clock, std::chrono::milliseconds>>
parseTraceRecord(std::string_view traceRecord)
{
    auto split1 = traceRecord.find('|');
    auto split2 = traceRecord.find('|', split1 + 1);
    auto host = traceRecord.substr(0, split1);
    auto tag = traceRecord.substr(split1 + 1, split2 - split1 - 1);
    auto stringTS = traceRecord.substr(split2 + 1);
    int64_t intTS = 0;
    auto err = std::from_chars(stringTS.data(), stringTS.data() + stringTS.size(), intTS).ec;
    INVARIANT(err == std::errc{}, "invalid trace TS");

    auto TS = std::chrono::floor<std::chrono::milliseconds>(
            std::chrono::system_clock::time_point(std::chrono::milliseconds(intTS)));

    return std::make_tuple(host, tag, TS);
}


}

void setup(bool _enabled, std::string _host)
{
    host = std::move(_host);
    enabled.store(_enabled, std::memory_order_relaxed);
}

bool TupleBufferSampler::probe()
{
    auto now = std::chrono::steady_clock::now();
    if (now - lastSample >= std::chrono::seconds(1))
    {
        lastSample = now;
        return true;
    }
    return false;
}


void sampleAndInitTrace(TupleBuffer& buffer, std::string_view tag, TupleBufferSampler& sampler)
{
    if (enabled && sampler.probe())
    {
        buildAndAppend(buffer, tag);
    }

}

void appendTrace(TupleBuffer& buffer, std::string_view tag)
{
    if (!buffer.getTrace().empty())
    {
        buildAndAppend(buffer, tag);;
    }
}


std::string formatTrace(std::vector<std::string>& trace)
{
    std::string res;
    std::optional<std::chrono::time_point<std::chrono::system_clock, std::chrono::milliseconds>> lastTS;
    for (auto& traceRecord : trace)
    {
        if (!res.empty())
        {
            res += " -> ";
        }
        auto [host, role, TS] = parseTraceRecord(traceRecord);
        res += fmt::format("{}|{}|{:%H:%M:%S}", host, role, TS);
        if (lastTS)
        {
            res += fmt::format(" (+{}ms)", std::chrono::duration_cast<std::chrono::milliseconds>(TS - *lastTS).count());
        }
        lastTS = TS;
    }
    return res;
}

}
