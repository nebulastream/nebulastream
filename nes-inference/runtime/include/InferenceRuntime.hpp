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
#include <filesystem>
#include <memory>
#include <span>
#include <string>
#include <vector>

#include <Model.hpp>

namespace NES
{

/// A model compiled once for several concurrent inferences, shared by the runtimes set up from it. On the CPU (OpenVINO), the
/// backend keeps one copy of the weights and one set of intermediate buffers per stream, and runs each inference on a thread of
/// its own for that stream. On the GPU (ONNX Runtime with CUDA), the runtimes run one session concurrently.
class SharedInferenceModel
{
public:
    struct Impl;

    /// Compiles `model` for `streams` concurrent inferences on the CPU (OpenVINO).
    static std::shared_ptr<const SharedInferenceModel> compile(const CompiledModel& model, size_t streams);

    /// Loads the ONNX model file `onnxModel` into ONNX Runtime with its CUDA execution provider (GPU 0), for concurrent
    /// inferences of the threads that set up a runtime on it. `model` is the registered model: its input and output tensors, in
    /// the order of the model's declared fields, which are matched to the ONNX model's tensors by name (else by position).
    /// ONNX Runtime is loaded at the first call from the file NES_ONNXRUNTIME_LIBRARY names (default: libonnxruntime.so.1.22.0
    /// from the library path); the CUDA libraries it needs must be on the library path.
    /// `sessions` caps the ONNX Runtime sessions of the model, one per input shape in use (0: NES_ONNXRUNTIME_MAX_SESSIONS, else 32).
    static std::shared_ptr<const SharedInferenceModel>
    compileOnnxCuda(const std::filesystem::path& onnxModel, const CompiledModel& model, size_t sessions);

    explicit SharedInferenceModel(std::unique_ptr<Impl> impl);
    ~SharedInferenceModel();
    SharedInferenceModel(const SharedInferenceModel&) = delete;
    SharedInferenceModel& operator=(const SharedInferenceModel&) = delete;
    SharedInferenceModel(SharedInferenceModel&&) = delete;
    SharedInferenceModel& operator=(SharedInferenceModel&&) = delete;

    [[nodiscard]] const Impl& implementation() const { return *impl; }

    [[nodiscard]] const std::vector<TensorSpec>& getInputs() const;

private:
    std::unique_ptr<Impl> impl;
};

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

    /// Create the runtime session on a model shared with other runtimes, which keeps the model alive. Each runtime is one
    /// concurrent inference of it. Must be called exactly once, instead of the other setup.
    void setup(std::shared_ptr<const SharedInferenceModel> model);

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
    void createStaging(const std::vector<TensorSpec>& inputs);

    struct Impl;
    std::unique_ptr<Impl> impl;
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    std::unique_ptr<std::byte[]> staging;
    size_t stagingSize = 0;
};

}
