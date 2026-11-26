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

#include <cstddef>
#include <span>
#include <Model.hpp>

namespace NES
{

/// Runs a compiled model for one worker thread: set each input, infer, read each output.
class RuntimeBackend
{
public:
    RuntimeBackend() = default;
    RuntimeBackend(const RuntimeBackend&) = delete;
    RuntimeBackend& operator=(const RuntimeBackend&) = delete;
    RuntimeBackend(RuntimeBackend&&) = delete;
    RuntimeBackend& operator=(RuntimeBackend&&) = delete;
    virtual ~RuntimeBackend() = default;

    virtual void setup(const CompiledModel& model) = 0;
    /// The data of input `index` for the next inference: the tensor's raw bytes in its element type. It is not copied and must
    /// stay valid until infer returns. Its size must fit the tensor's shape; it determines a dynamic dimension.
    virtual void setInput(size_t index, const std::byte* data, size_t size) = 0;
    virtual void infer() = 0;
    /// The raw bytes of output `index` of the last inference, valid until the next one.
    [[nodiscard]] virtual std::span<const std::byte> getOutput(size_t index) = 0;
};

}
