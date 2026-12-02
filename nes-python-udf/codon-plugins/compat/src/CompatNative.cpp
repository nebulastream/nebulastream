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
