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

#include <algorithm>
#include <expected>
#include <string_view>

#include <Identifiers/Identifiers.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
/// Keep this rule in sync with the catalog in `nes-coordinator/model/src/name.rs`.
/// A worker may use its full hostname or a separate key such as `sensor_gateway`.
inline std::expected<Host, Exception> tryParseWorkerName(const std::string_view name)
{
    constexpr auto maxLength = 255U;
    constexpr auto alphanumeric
        = [](const char byte) { return ('a' <= byte and byte <= 'z') or ('A' <= byte and byte <= 'Z') or ('0' <= byte and byte <= '9'); };
    if (name.empty() or name.size() > maxLength or not alphanumeric(name.front())
        or not std::ranges::all_of(name, [&](const char byte) { return alphanumeric(byte) or byte == '.' or byte == '_' or byte == '-'; }))
    {
        return std::unexpected{InvalidIdentifier("Worker name must match {}", "[A-Za-z0-9][A-Za-z0-9._-]{0,254}")};
    }
    return Host{name};
}
}
