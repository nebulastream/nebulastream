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

#include <CompatNative.hpp>

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <ctime>
#include <string>
#include <locale.h>
#include <NESCodonPlugin/ShortText.hpp>
#include <simdutf.h>

extern "C" int64_t nes_compat_valid_utf8(const char* data, const int64_t size)
{
    const auto length = static_cast<size_t>(size);
    if (length <= NESCodonPlugin::ShortTextSize && NESCodonPlugin::isShortAscii(data, length))
    {
        return 1;
    }
    return simdutf::validate_utf8(data, length) ? 1 : 0;
}

extern "C" int64_t nes_compat_valid_ascii(const char* data, const int64_t size)
{
    return simdutf::validate_ascii(data, static_cast<size_t>(size)) ? 1 : 0;
}

extern "C" int64_t nes_compat_b64decode(const char* data, const int64_t size, char* out, const int64_t urlsafe)
{
    if (size <= 0 || size % 4 != 0)
    {
        return -1;
    }
    const int64_t pads = (data[size - 1] == '=' ? 1 : 0) + (data[size - 2] == '=' ? 1 : 0);
    const int64_t expected = size / 4 * 3 - pads;
    size_t written = static_cast<size_t>(size / 4 * 3);
    const auto result = simdutf::base64_to_binary_safe(
        data,
        static_cast<size_t>(size),
        out,
        written,
        urlsafe != 0 ? simdutf::base64_url : simdutf::base64_default,
        simdutf::last_chunk_handling_options::strict);
    /// simdutf skips ASCII whitespace; a length other than the expected one means it skipped some, which CPython does too
    /// but within its own rules, so the exact loop decides.
    if (result.error != simdutf::error_code::SUCCESS || static_cast<int64_t>(written) != expected)
    {
        return -1;
    }
    return expected;
}

namespace
{
/// A C locale of its own, so that a process-wide setlocale() cannot change month and day names.
locale_t cLocale()
{
    static const locale_t locale = newlocale(LC_ALL_MASK, "C", nullptr);
    return locale;
}
}

extern "C" int64_t
nes_compat_strftime(const char* format, const int64_t formatSize, const int64_t* fields, char* out, const int64_t capacity)
{
    std::tm time{};
    time.tm_year = static_cast<int>(fields[0] - 1900);
    time.tm_mon = static_cast<int>(fields[1] - 1);
    time.tm_mday = static_cast<int>(fields[2]);
    time.tm_hour = static_cast<int>(fields[3]);
    time.tm_min = static_cast<int>(fields[4]);
    time.tm_sec = static_cast<int>(fields[5]);
    time.tm_wday = static_cast<int>((fields[6] + 1) % 7);
    time.tm_yday = static_cast<int>(fields[7] - 1);
    time.tm_isdst = static_cast<int>(fields[8]);
    const std::string terminated(format, static_cast<size_t>(formatSize));
    /// strftime returns 0 both for an empty result and for a buffer that is too small. CPython grows the buffer up to
    /// 256 times the format length and then takes 0 as an empty result (Modules/timemodule.c); this does the same.
    std::string buffer;
    for (size_t size = 1024 + terminated.size(); size <= 256 * terminated.size() + 1024; size *= 2)
    {
        buffer.resize(size);
        const auto length = strftime_l(buffer.data(), buffer.size(), terminated.c_str(), &time, cLocale());
        if (length > 0 || terminated.empty())
        {
            if (static_cast<int64_t>(length) <= capacity)
            {
                std::memcpy(out, buffer.data(), length);
            }
            return static_cast<int64_t>(length);
        }
    }
    return 0;
}

extern "C" int64_t nes_compat_strptime(
    const char* string, const int64_t stringSize, const char* format, const int64_t formatSize, int64_t* fields)
{
    std::tm time{};
    time.tm_year = static_cast<int>(fields[0] - 1900);
    time.tm_mon = static_cast<int>(fields[1] - 1);
    time.tm_mday = static_cast<int>(fields[2]);
    time.tm_hour = static_cast<int>(fields[3]);
    time.tm_min = static_cast<int>(fields[4]);
    time.tm_sec = static_cast<int>(fields[5]);
    const std::string terminatedString(string, static_cast<size_t>(stringSize));
    const std::string terminatedFormat(format, static_cast<size_t>(formatSize));
    const char* end = strptime_l(terminatedString.c_str(), terminatedFormat.c_str(), &time, cLocale());
    if (end == nullptr)
    {
        return -1;
    }
    fields[0] = time.tm_year + 1900;
    fields[1] = time.tm_mon + 1;
    fields[2] = time.tm_mday;
    fields[3] = time.tm_hour;
    fields[4] = time.tm_min;
    fields[5] = time.tm_sec;
    return end - terminatedString.c_str();
}
