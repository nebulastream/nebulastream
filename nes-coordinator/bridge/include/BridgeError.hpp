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

#include <utility>

#include <cpptrace/from_current.hpp>
#include <fmt/format.h>
#include <rust/cxx.h>
#include <ErrorHandling.hpp>

namespace rust::behavior
{
/// Replaces the cxx handler for C++ exceptions, which converts an exception into the error of a Rust `Result`.
/// The default handler passes only `what()`, so Rust would lose the error code.
/// This handler writes the code in front of the message, and `coded` in `src/error.rs` parses that form.
/// A `rust::Error` is a failure from the Rust side of the call, which during planning is a catalog failure.
/// Its message already has that form, so the handler passes it on unchanged.
/// NOTE: cxx uses this handler only in a bridge module that includes this header.
/// A module without the include still compiles and uses the default handler, so its C++ failures reach Rust as `UnknownException`.
/// See https://github.com/dtolnay/cxx/blob/1.0.197/book/src/binding/result.md.
template <typename Try, typename Fail>
/// NOLINTNEXTLINE(cppcoreguidelines-missing-std-forward) both handlers call fail, so neither may move from it
static void trycatch(Try&& func, Fail&& fail) noexcept
{
    cpptrace::try_catch(
        std::forward<Try>(func),
        [&](const ::rust::Error& relayed) { fail(relayed.what()); },
        [&]
        {
            const auto error = NES::wrapExternalException();
            fail(fmt::format("({}): {}", error.code(), error.what()));
        });
}
}
