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

#ifdef NES_EVENT_TRACE_ENABLED
    #include <cstdint>
    #include <string>
    #include <string_view>
    #include <Util/EventTrace.hpp>
#endif

/// The backends behind Util/EventTrace.hpp. EventTrace.cpp forwards every call to each backend that is compiled in.
/// counterCreated and counterDestroyed are called with the sampler's lock held, so they never run concurrently.

#ifdef NES_EVENT_TRACE_RING
namespace NES::EventTrace::Ring
{
/// Constructs the backend's state. The sampler calls it before it starts, so the state is destroyed after the sampler at exit.
void init();
/// Creates the files on the first call, when recording turns on.
void start();
void setFilePrefix(std::string prefix);
void record(uint16_t type, Kind kind, const void* payload, uint32_t size) noexcept;
void writePlan(std::string_view plan);
void counterCreated(uint64_t id, std::string_view name);
void counterDestroyed(uint64_t id);
}
#endif

#ifdef NES_EVENT_TRACE_ITT
namespace NES::EventTrace::Itt
{
/// Constructs the backend's state. The sampler calls it before it starts, so the state is destroyed after the sampler at exit.
void init();
void record(uint16_t type, Kind kind, const void* payload, uint32_t size) noexcept;
void counterCreated(uint64_t id, std::string_view name);
void counterDestroyed(uint64_t id);
}
#endif
