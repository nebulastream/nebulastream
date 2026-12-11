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

#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <expected>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>
#include <InferenceChannel.hpp>
#include <InferenceLaunchThread.hpp>
#include <InferenceRuntime.hpp>

namespace NES
{

struct InferenceSourceConfig
{
    /// Id of the channel the `Inference` sink of the same model operator hands its buffers to.
    std::string channel;
    /// The file the model was registered from (CREATE MODEL): an .onnx file or a TensorRT engine (.plan).
    std::string model;
    /// Comma-separated positions of the model's input and output fields among the fields of the buffers, in the order of the model's
    /// declared fields.
    std::string inputs;
    std::string outputs;
    /// The most inferences on the GPU at the same time (call slots), spread over the GPUs.
    uint64_t concurrentCalls = 1;
    /// GPU (TensorRT) or TPU (PJRT, a StableHLO module).
    std::string device = "GPU";
    /// For the engine that TensorRT builds from an .onnx file, see ModelExecution.
    std::string precision = "FP32";
    std::string shapes;

    static std::expected<InferenceSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// The second half of a model operator that runs on the GPU or the TPU (CREATE MODEL ... SET ('GPU' | 'TPU' AS DEVICE)). It takes the
/// buffers from the `Inference` sink of the operator, runs the model on each of their rows with TensorRT (GPU) or PJRT (TPU), writes the
/// outputs into their slots of the same
/// buffer, and passes the buffer on. The buffers keep their origin id, sequence and chunk number and watermark. They leave in the order
/// their inferences end.
///
/// The source has no thread of its own: the one launch thread of the process (InferenceLaunchThread) submits the rows and collects the
/// results of all sources, without waiting for the device. The buffers are in the row layout, and each model field is VARSIZED (one per
/// tensor, holding its raw bytes).
class InferenceSource final : public Source
{
public:
    static constexpr std::string_view NAME = "Inference";

    InferenceSource(const InferenceSourceConfig& config, const SourceDescriptor& sourceDescriptor);
    ~InferenceSource() override;
    InferenceSource(const InferenceSource&) = delete;
    InferenceSource& operator=(const InferenceSource&) = delete;
    InferenceSource(InferenceSource&&) = delete;
    InferenceSource& operator=(InferenceSource&&) = delete;

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override;

    [[nodiscard]] bool providesBuffers() const override { return true; }

    std::optional<TupleBuffer> nextBuffer(const std::stop_token& stopToken) override;
    void open(std::shared_ptr<AbstractBufferProvider> bufferProvider) override;
    void close() override;

    /// Origin id, sequence and chunk number and watermark are taken over from the input.
    [[nodiscard]] bool addsMetadata() const override { return true; }

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    /// Where a field of the model is in a row.
    struct FieldSlot
    {
        uint64_t offset;
        bool nullable;
    };

    /// The model on its device, for `concurrentCalls` calls at the same time.
    [[nodiscard]] std::unique_ptr<AsyncInference> openOnDevice() const;

    /// One turn on the launch thread: finishes the ready calls, passes on each buffer whose rows are all done, and submits rows while
    /// call slots are free. Does not wait.
    InferenceLaunchThread::StepResult step();

    InferenceSourceConfig config;
    std::vector<FieldSlot> inputs;
    std::vector<FieldSlot> outputs;
    uint64_t tupleSize = 0;

    std::optional<InferenceChannel::Lease> channel;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    std::unique_ptr<AsyncInference> inference;
    std::shared_ptr<InferenceLaunchThread> launchThread;
    std::optional<size_t> launchStep;

    /// A buffer whose rows are being inferred. std::list keeps it in place while others come and go.
    struct PendingBuffer
    {
        TupleBuffer buffer;
        uint64_t nextRow = 0;
        size_t outstanding = 0;
    };

    struct Call
    {
        size_t id;
        std::list<PendingBuffer>::iterator owner;
        uint64_t row;
    };

    /// Only the launch thread uses these.
    std::list<PendingBuffer> pendingBuffers;
    std::vector<Call> calls;
    bool channelEnded = false;

    /// Between the launch thread and the source thread.
    std::mutex mutex;
    std::condition_variable_any resultReady;
    std::deque<TupleBuffer> results;
    bool ended = false;
    std::exception_ptr failure;
};

}
