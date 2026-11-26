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
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <Model.hpp>

namespace NES
{

/// Wraps the inference runtime. Owns the compiled model, its input/output byte
/// buffers and the cached function handle. One wrapper is consumed by exactly
/// one worker thread at a time (no internal synchronization). The implementation
/// is pimpl'd so consumers of this header don't pull in the runtime backend.
class InferenceRuntime
{
public:
    InferenceRuntime();
    ~InferenceRuntime();

    InferenceRuntime(const InferenceRuntime&) = delete;
    InferenceRuntime& operator=(const InferenceRuntime&) = delete;
    InferenceRuntime(InferenceRuntime&&) noexcept;
    InferenceRuntime& operator=(InferenceRuntime&&) noexcept;

    /// Create the runtime session from the compiled model. Must be called exactly once.
    void setup(const CompiledModel& model);

    /// The data of input `index` for the next inference (raw bytes in the tensor's element type, not copied).
    void setInput(size_t index, const std::byte* data, size_t size);

    /// Run inference on the inputs that were set.
    void infer();

    /// The raw bytes of output `index` of the last inference, valid until the next one.
    [[nodiscard]] std::span<const std::byte> getOutput(size_t index);

    /// A buffer for the one static input tensor of a model with FLOAT32 fields, which the generated code fills element by
    /// element before it passes it as input 0.
    [[nodiscard]] std::byte* getStagingBuffer() { return staging.get(); }

    [[nodiscard]] size_t getStagingSize() const { return stagingSize; }

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    std::unique_ptr<std::byte[]> staging;
    size_t stagingSize = 0;
};

}
