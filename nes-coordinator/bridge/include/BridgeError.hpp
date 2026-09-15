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
#include <string>

#include <nes-coordinator-bridge/error.h>
#include <rust/cxx.h>
#include <ErrorHandling.hpp>

namespace NES::Bridge
{

/// Converts an exception into the error struct that crosses the FFI boundary, with its code.
/// A thrown exception would reach Rust as a message only.
/// Code 0 means no error, and no exception has that code.
inline BridgeError toBridgeError(const Exception& exception)
{
    return {.code = static_cast<uint16_t>(exception.code()), .msg = rust::String{std::string{exception.what()}}};
}

/// Whether the call that returned this error struct succeeded.
inline bool isOk(const BridgeError& error)
{
    return error.code == 0;
}

/// Throws the error that a Rust call reported, as an exception with the same code.
inline void throwIfError(const BridgeError& error)
{
    if (!isOk(error))
    {
        throw Exception{std::string{error.msg}, error.code};
    }
}

}
