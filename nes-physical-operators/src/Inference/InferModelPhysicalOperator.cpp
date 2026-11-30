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

#include <InferModelPhysicalOperator.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/Record.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/ModelMemoryReservation.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/ModelInferenceMode.hpp>
#include <magic_enum/magic_enum.hpp>
#include <nautilus/function.hpp>
#include <nautilus/std/cstring.h>
#include <InferenceRuntime.hpp>
#include <val_ptr.hpp>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Arena.hpp>
#include <CompilationContext.hpp>
#include <ErrorHandling.hpp>
#include <ExecutionContext.hpp>
#include <Model.hpp>
#include <PhysicalOperator.hpp>
#include <PipelineExecutionContext.hpp>
#include <static.hpp>
#include <val_arith.hpp>

namespace NES::detail
{

namespace
{
/// Model size S: graph and weights of the payload.
size_t modelSize(const OpenVinoModel& payload)
{
    return payload.modelGraph.size + payload.modelWeights.size;
}

/// Reserved once per model: the payload, unless the worker reserved it when it received the plan, and the parsed model.
size_t sharedModelReservation(const OpenVinoModel& payload)
{
    return (payload.modelGraph.reservation ? 0 : modelSize(payload)) + modelSize(payload);
}

/// Reserved per operator for Shared(N): one compiled model and N streams.
size_t sharedOperatorReservation(const OpenVinoModel& payload, size_t streams, size_t streamMemory)
{
    return modelSize(payload) + (streams * streamMemory);
}

/// Payload and parsed model exist once per model payload: all operators of a plan that use the same model share
/// the payload, and the parse cache is keyed by it. Their reservation is shared the same way, keyed by the buffer
/// provider and the payload, and released with the last operator holding it.
struct SharedModelReservations
{
    std::mutex mutex;
    std::map<std::pair<const AbstractBufferProvider*, const std::byte*>, std::weak_ptr<ModelMemoryReservation>> reservations;
};

SharedModelReservations& sharedModelReservations()
{
    static SharedModelReservations shared;
    return shared;
}
}


/// Per-operator pool of inference runtimes, one per worker thread. Owns the compiled model (for deferred init at
/// setup), the thread-local runtime vector, and the model memory reservation. Copy: each runtime compiles its own
/// model. Shared: all runtimes share one compiled model with numStreams streams.
struct ThreadLocalRuntimeWrapper
{
    ThreadLocalRuntimeWrapper(CompiledModel model, ModelInferenceMode mode, std::optional<uint64_t> numStreams, uint64_t copyMaxSizeInBytes)
        : model(std::move(model)), mode(mode), numStreams(numStreams), copyMaxSizeInBytes(copyMaxSizeInBytes)
    {
    }

    /// Frees the compiled models and gives their model memory back, when the pipeline terminates or is set up again.
    void release()
    {
        wrappers.clear();
        reservation.reset();
        modelReservation.reset();
        parsedModel.reset();
    }

    void setup(size_t numThreads, AbstractBufferProvider& bufferProvider)
    {
        release();

        /// With S the model size and a the memory of one stream: the payload and the parsed model once per model (shared
        /// with other operators of the same model), and per operator one copy of the weights per compiled model, plus
        /// one stream per thread (copy) or N streams (shared).
        const auto& backendModel = model.getBackendModel();
        const size_t modelSize = detail::modelSize(backendModel);
        std::optional<ModelMemoryReservation> readReservation;
        {
            auto& shared = sharedModelReservations();
            const std::scoped_lock lock(shared.mutex);
            std::erase_if(shared.reservations, [](const auto& entry) { return entry.second.expired(); });
            auto& entry = shared.reservations[{&bufferProvider, backendModel.modelGraph.buffer.get()}];
            modelReservation = entry.lock();
            if (!modelReservation)
            {
                const size_t payloadAndParsedSize = sharedModelReservation(backendModel);
                auto payloadAndParsed = bufferProvider.reserveModelMemory(payloadAndParsedSize);
                /// Reading the model holds one more copy of its weights until it is parsed.
                readReservation = bufferProvider.reserveModelMemory(modelSize);
                if (!payloadAndParsed || !readReservation)
                {
                    throw CannotAllocateBuffer(
                        "reading a model of {}B needs {}B of model memory, more than is left of worker.model_memory_in_bytes",
                        modelSize,
                        payloadAndParsedSize + modelSize);
                }
                modelReservation = std::make_shared<ModelMemoryReservation>(std::move(*payloadAndParsed));
                entry = modelReservation;
            }
        }
        parsedModel = InferenceRuntime::load(model);
        const size_t streamMemory = InferenceRuntime::estimateStreamMemory(model);
        readReservation.reset();
        const size_t copyCost = numThreads * (modelSize + streamMemory);
        const auto sharedCost = [&](size_t streams) { return sharedOperatorReservation(backendModel, streams, streamMemory); };

        /// nullopt: copy.
        std::optional<size_t> chosenStreams;
        const auto tryCopy = [&]
        {
            reservation = bufferProvider.reserveModelMemory(copyCost);
            return reservation.has_value();
        };
        /// Each inference blocks its worker thread, so streams beyond the number of worker threads would stay idle.
        const auto tryShared = [&](size_t maxStreams, size_t minStreams)
        {
            for (size_t streams = std::min(maxStreams, numThreads); streams >= minStreams && streams > 0; --streams)
            {
                reservation = bufferProvider.reserveModelMemory(sharedCost(streams));
                if (reservation)
                {
                    chosenStreams = streams;
                    return true;
                }
            }
            return false;
        };

        bool fits = false;
        switch (mode)
        {
            case ModelInferenceMode::THROUGHPUT:
                fits = (modelSize <= copyMaxSizeInBytes && tryCopy()) || tryShared(numThreads, 1);
                break;
            case ModelInferenceMode::MEMORY:
                /// Streams whose memory stays below one more copy of the model.
                fits = tryShared(streamMemory == 0 ? numThreads : std::max<size_t>(1, modelSize / streamMemory), 1);
                break;
            case ModelInferenceMode::COPY:
                fits = tryCopy();
                break;
            case ModelInferenceMode::SHARED: {
                const auto streams = std::min<size_t>(numStreams.value_or(numThreads), numThreads);
                fits = tryShared(streams, streams);
                break;
            }
        }
        if (!fits)
        {
            throw CannotAllocateBuffer(
                "a model of {}B with {} worker threads in {} mode does not fit what is left of worker.model_memory_in_bytes",
                modelSize,
                numThreads,
                magic_enum::enum_name(mode));
        }
        NES_INFO(
            "MODEL_INFERENCE: mode={}, case={}, streams={}, model={}B, stream memory estimate={}B, worker threads={}, reserved={}B, "
            "shared with other operators of the model={}B",
            magic_enum::enum_name(mode),
            chosenStreams ? "shared" : "copy",
            chosenStreams.value_or(1),
            modelSize,
            streamMemory,
            numThreads,
            reservation->getBytes(),
            modelReservation->getBytes());

        wrappers.reserve(numThreads);
        if (!chosenStreams)
        {
            for (size_t i = 0; i < numThreads; ++i)
            {
                wrappers.emplace_back();
                wrappers.back().setup(model);
            }
            return;
        }
        wrappers.emplace_back();
        wrappers.back().setup(model, *chosenStreams);
        for (size_t i = 1; i < numThreads; ++i)
        {
            wrappers.emplace_back();
            wrappers.back().setupShared(wrappers.front());
        }
    }

    [[nodiscard]] InferenceRuntime& getHandle(WorkerThreadId thread) { return wrappers[thread.getRawValue() % wrappers.size()]; }

    CompiledModel model;
    ModelInferenceMode mode;
    /// SHARED only; unset: one stream per worker thread.
    std::optional<uint64_t> numStreams;
    uint64_t copyMaxSizeInBytes;
    std::vector<InferenceRuntime> wrappers;
    /// Keeps the parsed model alive for the operator's lifetime; it is freed with the last operator of the model.
    std::shared_ptr<const void> parsedModel;
    /// This operator's repacked weights and streams; released with the operator.
    std::optional<ModelMemoryReservation> reservation;
    /// Payload and parsed model, shared with the other operators of the same model.
    std::shared_ptr<ModelMemoryReservation> modelReservation;
};

}

namespace NES
{

namespace
{

using detail::ThreadLocalRuntimeWrapper;

void setupSessions(ThreadLocalRuntimeWrapper* twl, PipelineExecutionContext* pec)
{
    twl->setup(pec->getNumberOfWorkerThreads(), *pec->getBufferManager());
}

void releaseSessions(ThreadLocalRuntimeWrapper* twl)
{
    twl->release();
}

int8_t* getInputBuffer(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) std::byte* to int8_t* for nautilus pointer arithmetic
    return reinterpret_cast<int8_t*>(twl->getHandle(thread).getInputData());
}

int8_t* getOutputBuffer(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) std::byte* to int8_t* for nautilus pointer arithmetic
    return reinterpret_cast<int8_t*>(twl->getHandle(thread).getOutputData());
}

void infer(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    twl->getHandle(thread).infer();
}

}

size_t InferModelPhysicalOperator::minimumModelMemory(
    std::span<const detail::OpenVinoModel> operatorModels, const AbstractBufferProvider& bufferProvider)
{
    /// Every model reserves its shared part once, unless running operators of the model already hold it; every operator at
    /// least Shared(1) without its stream (a >= 0). The copy held while a model is parsed is left out: it is released before
    /// the operators of the model reserve.
    auto& shared = detail::sharedModelReservations();
    const std::scoped_lock lock(shared.mutex);
    size_t bytes = 0;
    std::vector<const std::byte*> seen;
    for (const auto& payload : operatorModels)
    {
        const auto* payloadOwner = payload.modelGraph.buffer.get();
        if (std::ranges::find(seen, payloadOwner) == seen.end())
        {
            seen.push_back(payloadOwner);
            const auto entry = shared.reservations.find({&bufferProvider, payloadOwner});
            if (entry == shared.reservations.end() || entry->second.expired())
            {
                bytes += detail::sharedModelReservation(payload);
            }
        }
        bytes += detail::sharedOperatorReservation(payload, 0, 0);
    }
    return bytes;
}

InferModelPhysicalOperator::InferModelPhysicalOperator(
    CompiledModel model,
    ModelInferenceMode mode,
    std::optional<uint64_t> numStreams,
    uint64_t copyMaxSizeInBytes,
    std::vector<QualifiedIdentifier> inputFieldNames,
    std::vector<QualifiedIdentifier> outputFieldNames,
    bool varsizedInput,
    bool varsizedOutput)
    : inputFieldNames(std::move(inputFieldNames))
    , outputFieldNames(std::move(outputFieldNames))
    , outputSize(model.outputSize())
    , varsizedInput(varsizedInput)
    , varsizedOutput(varsizedOutput)
{
    threadLocal = std::make_shared<ThreadLocalRuntimeWrapper>(std::move(model), mode, numStreams, copyMaxSizeInBytes);
}

void InferModelPhysicalOperator::setup(ExecutionContext& executionCtx, CompilationContext& compilationContext) const
{
    setupChild(executionCtx, compilationContext);
    nautilus::invoke(setupSessions, nautilus::val<ThreadLocalRuntimeWrapper*>(threadLocal.get()), executionCtx.pipelineContext);
}

void InferModelPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    const auto runtime = nautilus::val<ThreadLocalRuntimeWrapper*>(threadLocal.get());
    const auto inputBuffer = nautilus::invoke(getInputBuffer, runtime, ctx.workerThreadId);

    if (varsizedInput)
    {
        const auto& value = record.read(inputFieldNames.at(0));
        auto varSized = value.getRawValueAs<VariableSizedData>();
        nautilus::memcpy(inputBuffer, varSized.getContent(), varSized.getSize());
    }
    else
    {
        for (nautilus::static_val<size_t> i = 0; i < inputFieldNames.size(); ++i)
        {
            const auto value = record.read(inputFieldNames.at(nautilus::static_val<int>(i)));
            const auto memPos = inputBuffer + nautilus::val<uint64_t>(i * sizeof(float));
            value.writeToMemory(memPos);
        }
    }

    nautilus::invoke(infer, runtime, ctx.workerThreadId);

    const auto outputBuffer = nautilus::invoke(getOutputBuffer, runtime, ctx.workerThreadId);

    if (varsizedOutput)
    {
        const auto outputSizeBytes = nautilus::val<uint64_t>(outputSize);
        auto output = ctx.pipelineMemoryProvider.arena.allocateVariableSizedData(outputSizeBytes);
        nautilus::memcpy(output.getContent(), outputBuffer, outputSizeBytes);
        record.write(outputFieldNames.at(0), VarVal(output));
    }
    else
    {
        const DataType floatType{DataType::Type::FLOAT32, DataType::NULLABLE::NOT_NULLABLE};
        for (nautilus::static_val<size_t> i = 0; i < outputFieldNames.size(); ++i)
        {
            const auto memPos = outputBuffer + nautilus::val<uint64_t>(i * sizeof(float));
            const auto result = VarVal::readNonNullableVarValFromMemory(memPos, floatType);
            record.write(outputFieldNames.at(i), result);
        }
    }

    executeChild(ctx, record);
}

void InferModelPhysicalOperator::terminate(ExecutionContext& executionCtx) const
{
    nautilus::invoke(releaseSessions, nautilus::val<ThreadLocalRuntimeWrapper*>(threadLocal.get()));
    terminateChild(executionCtx);
}

std::optional<PhysicalOperator> InferModelPhysicalOperator::getChild() const
{
    return child;
}

void InferModelPhysicalOperator::setChild(PhysicalOperator newChild)
{
    this->child = std::move(newChild);
}

}
