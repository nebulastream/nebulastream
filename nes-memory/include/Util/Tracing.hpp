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
#include <string>
#include <string_view>
#include <vector>
#include <Runtime/TupleBuffer.hpp>

namespace NES::Tracing
{

void setup(bool enabled, std::string host);

class TupleBufferSampler
{
public:
    bool probe();
private:
    std::chrono::steady_clock::time_point lastSample{};
};

void sampleAndInitTrace(TupleBuffer& buffer, std::string_view tag, TupleBufferSampler& sampler);

void appendTrace(TupleBuffer& buffer, std::string_view tag);

std::string formatTrace(std::vector<std::string>& trace);

}
