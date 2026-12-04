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
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <vector>
#include <Runtime/TupleBuffer.hpp>

#include <Model.hpp>

namespace NES
{

/// A model compiled once for several concurrent inferences, shared by the runtimes set up from it. On the CPU (OpenVINO), the
/// backend keeps one copy of the weights and one set of intermediate buffers per stream, and runs each inference on a thread of
/// its own for that stream.
class SharedInferenceModel
{
public:
    struct Impl;

    /// Compiles `model` for `streams` concurrent inferences on the CPU (OpenVINO).
    static std::shared_ptr<const SharedInferenceModel> compile(const CompiledModel& model, size_t streams);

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

/// How TensorRT builds an engine from an .onnx file.
struct TensorRtOptions
{
    bool fp16 = false;
    /// For the inputs with a dynamic extent.
    std::vector<ShapeRange> shapes;
};

/// Inferences of a model on the GPU that one thread drives without waiting for the GPU (TensorRT): a call
/// copies the inputs, enqueues the model and the copy of the outputs to pinned host memory on the stream of a free call slot, and
/// returns; the caller polls the call and reads the outputs once it is ready. A slot runs one call at a time.
class AsyncInference
{
public:
    AsyncInference() = default;
    AsyncInference(const AsyncInference&) = delete;
    AsyncInference& operator=(const AsyncInference&) = delete;
    AsyncInference(AsyncInference&&) = delete;
    AsyncInference& operator=(AsyncInference&&) = delete;
    virtual ~AsyncInference() = default;

    /// Starts an inference on `inputs` (the raw bytes of each input tensor, in the order of the model's inputs). They must stay valid
    /// and unchanged until the call is ready: the GPU may read an input from a buffer of `inputBuffers` directly. Returns the call's
    /// id, or nothing if no call slot is free.
    [[nodiscard]] virtual std::optional<size_t> trySubmit(std::span<const std::span<const std::byte>> inputs) = 0;
    /// Gives buffers of at least the given size from which the GPU reads an input without a copy on the host (or nothing, e.g. for a
    /// small size). Usable from any thread, also after this object is gone. Empty if the backend has none.
    [[nodiscard]] virtual std::function<std::optional<TupleBuffer>(size_t)> inputBuffers() { return {}; }
    /// Whether the call's outputs are in host memory.
    [[nodiscard]] virtual bool ready(size_t call) = 0;
    /// From the start of the copies of a ready call to the GPU until its outputs were in host memory, on the clock of the GPU. Nothing
    /// if the backend did not measure it: it measures calls that were submitted while the event trace records.
    [[nodiscard]] virtual std::optional<uint64_t> gpuNanoseconds(size_t /*call*/) { return std::nullopt; }
    /// The raw bytes of output `index` of a ready call, valid until finish.
    [[nodiscard]] virtual std::span<const std::byte> output(size_t call, size_t index) = 0;
    /// Output `index` of a ready call as a buffer that the GPU wrote into, for the caller to keep: the output is the first
    /// output(call, index).size() bytes. Nothing if the backend has the output only in memory of its own (then copy it).
    [[nodiscard]] virtual std::optional<TupleBuffer> takeOutput(size_t /*call*/, size_t /*index*/) { return std::nullopt; }
    /// Frees the call's slot.
    virtual void finish(size_t call) = 0;

    /// For a model file: a TensorRT engine (.plan), or an .onnx file, from which TensorRT builds an engine with `options` (see
    /// loadTensorRtEngine). The engine's tensors are matched to the model's `inputs` and `outputs` by name, else by position. One engine per
    /// GPU that CUDA shows (CUDA_VISIBLE_DEVICES); at most `calls` calls at the same time, which spread over the GPUs.
    static std::unique_ptr<AsyncInference> createTensorRt(
        const std::filesystem::path& model,
        const std::vector<TensorSpec>& inputs,
        const std::vector<TensorSpec>& outputs,
        const TensorRtOptions& options,
        size_t calls);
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
