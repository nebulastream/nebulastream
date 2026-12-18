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

#include <expected>
#include <ErrorHandling.hpp>

namespace NES
{
/// Operational outcome of an async invocation. Retry policy never depends on a thrown exception.
struct AsyncError
{
    Exception exception;
    bool retryable = false;

    static AsyncError cancelled() { return {.exception = IOError("Async operation cancelled"), .retryable = false}; }
};

template <typename T>
using AsyncResult = std::expected<T, AsyncError>;
}
