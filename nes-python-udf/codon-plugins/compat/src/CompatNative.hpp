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

/// The native half of the compat plugin (codon/nes_compat.codon, codon/base64.codon): SIMD scans and base64 decoding with
/// simdutf. The Codon side keeps CPython's semantics: these functions only answer for the common, clean case, and the
/// Codon code handles everything else.
extern "C"
{
/// 1 if the bytes are valid UTF-8 (no overlong forms, no surrogates, at most U+10FFFF), else 0.
int64_t nes_compat_valid_utf8(const char* data, int64_t size);

/// 1 if all bytes are below 0x80, else 0.
int64_t nes_compat_valid_ascii(const char* data, int64_t size);

/// Decodes clean base64: size a multiple of 4, only alphabet characters and at most two '=' at the end. Returns the number
/// of bytes written to out (at least size / 4 * 3 bytes of room), or -1 if the input is not clean; the caller then decodes
/// it with its exact loop (CPython skips characters outside the alphabet, and has its own padding rules and errors).
int64_t nes_compat_b64decode(const char* data, int64_t size, char* out, int64_t urlsafe);

/// time.strftime with libc's strftime in the C locale, as CPython's with its default LC_TIME. fields holds year, month
/// (1-12), day, hour, minute, second, weekday (Monday 0), day of the year (1-366) and isdst. Returns the length of the
/// result and writes it to out if it fits in capacity bytes; the caller calls again with a larger buffer if not.
int64_t nes_compat_strftime(const char* format, int64_t formatSize, const int64_t* fields, char* out, int64_t capacity);

/// time.strptime with libc's strptime in the C locale. fields holds the defaults on entry (CPython's: 1900-01-01
/// 00:00:00) and year, month (1-12), day, hour, minute and second on return. Returns -1 if the string does not match
/// the format, else the number of bytes that the format consumed.
int64_t nes_compat_strptime(const char* string, int64_t stringSize, const char* format, int64_t formatSize, int64_t* fields);
}
