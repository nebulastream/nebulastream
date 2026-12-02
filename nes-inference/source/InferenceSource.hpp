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
#include <thread>
#include <vector>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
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
    /// The file the model was registered from (CREATE MODEL); imported through the process-wide cache of imported models.
    std::string model;
    /// Comma-separated positions of the model's input and output fields among the fields of the buffers, in the order of the model's
    /// declared fields.
    std::string inputs;
    std::string outputs;
    /// Number of concurrent inferences: inference threads, and streams of the one compiled model.
    uint64_t threads = 1;
    /// CPU (OpenVINO) or GPU (prototype: ONNX Runtime with CUDA, for a model registered from an .onnx file or with an .onnx file of the
    /// same name next to it; others stay on the CPU).
    std::string device = "CPU";
    /// On the GPU: most ONNX Runtime sessions of the model, one per input shape in use; 0 for the default.
    uint64_t sessions = 0;

    static std::expected<InferenceSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// The second half of a model operator that runs on inference threads of its own (optimizer.inference_threads). The model is compiled
/// once, for as many streams as the source has threads. Each thread takes a buffer from the `Inference` sink of the operator, runs
/// the model on each of its rows, writes the outputs into their slots of the same buffer, and passes the buffer on. The buffers keep
/// their origin id, sequence and chunk number and watermark; they leave in the order their inferences end.
/// The buffers are in the row layout. The fields of a side are all VARSIZED (one per tensor) or all FLOAT32 (one per element of the
/// one tensor), as for the operator.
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
        bool varSized;
    };

    /// Takes buffers from the channel and runs the model on them until the channel ends or the source stops.
    void run(size_t index, const std::stop_token& stopToken);
    /// One turn of a model on the GPU with asynchronous inference (AsyncInference), on the launch thread: finishes the ready calls,
    /// passes on each buffer whose rows are all done, and submits rows while sessions are free. Does not wait.
    InferenceLaunchThread::StepResult stepAsync();
    void inferBuffer(InferenceRuntime& runtime, TupleBuffer& buffer) const;

    InferenceSourceConfig config;
    std::vector<FieldSlot> inputs;
    std::vector<FieldSlot> outputs;
    uint64_t tupleSize = 0;

    std::optional<InferenceChannel::Lease> channel;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    std::vector<InferenceRuntime> runtimes;
    std::unique_ptr<AsyncInference> asyncInference;
    std::vector<std::jthread> threads;
    /// With asynchronous inference: the launch thread that runs `stepAsync`, and the state of the step.
    std::shared_ptr<InferenceLaunchThread> launchThread;
    std::optional<size_t> launchStep;
    /// A buffer whose rows are being inferred; std::list keeps it in place while others come and go.
    struct PendingBuffer
    {
        TupleBuffer buffer;
        uint64_t nextRow = 0;
        size_t outstanding = 0;
        double waitStart = 0;
        double taken = 0;
        size_t queued = 0;
    };
    struct AsyncCall
    {
        size_t id;
        std::list<PendingBuffer>::iterator owner;
        uint64_t row;
    };
    std::list<PendingBuffer> pendingBuffers;
    std::vector<AsyncCall> asyncCalls;
    bool channelEnded = false;
    double asyncWaitStart = 0;

    /// The trace (NES_INFERENCE_TRACE_DIR): per buffer, when a thread started to wait for it, got it, and ended its inference,
    /// with its rows and the buffers left in the channel; and per result, when it was ready and when it was passed on.
    struct TracedBuffer
    {
        size_t thread;
        double waitStart;
        double taken;
        double inferred;
        uint64_t rows;
        size_t queued;
    };
    std::optional<std::string> traceDirectory;
    std::vector<std::vector<TracedBuffer>> tracedBuffers;
    std::vector<std::pair<double, double>> tracedResults;
    void writeTrace();

    std::mutex mutex;
    std::condition_variable_any resultReady;
    /// Signals that nextBuffer took a result. An inference thread takes its next input only while fewer than
    /// `threads` results wait: when the plan downstream applies backpressure and the source thread stops taking results,
    /// the inference threads stop as well, so the channel fills and the sink in front sees it full (backpressure
    /// travels upstream instead of results piling up here).
    std::condition_variable_any resultSpace;
    std::deque<TupleBuffer> results;
    std::deque<double> resultReadyTimes;
    size_t endedThreads = 0;
    /// The inference threads, or 1 for the step of the launch thread; the results end once all of them have ended.
    size_t workers = 0;
    std::exception_ptr failure;
};

}
