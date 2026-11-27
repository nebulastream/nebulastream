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
#include <memory>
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

/// Per-operator pool of inference runtimes, one per worker thread. Owns the compiled model (for deferred init at
/// setup), the thread-local runtime vector, and the model memory reservation. Copy: each runtime compiles its own
/// model. Shared: all runtimes share one compiled model with numStreams streams.
struct ThreadLocalRuntimeWrapper
{
    ThreadLocalRuntimeWrapper(CompiledModel model, ModelInferenceMode mode, uint64_t numStreams, uint64_t copyMaxSizeInBytes)
        : model(std::move(model)), mode(mode), numStreams(numStreams), copyMaxSizeInBytes(copyMaxSizeInBytes)
    {
    }

    void setup(size_t numThreads, AbstractBufferProvider& bufferProvider)
    {
        wrappers.clear();
        reservation.reset();

        /// Per operator, with S the model size and a the memory of one stream: the payload, the parsed model and one
        /// copy of the weights per compiled model, plus one stream per thread (copy) or N streams (shared).
        const auto& backendModel = model.getBackendModel();
        const size_t modelSize = backendModel.modelGraph.size + backendModel.modelWeights.size;
        size_t streamMemory = 0;
        {
            /// Reading the model holds one more copy of its weights until it is parsed.
            const auto readReservation = bufferProvider.reserveModelMemory(modelSize);
            if (!readReservation)
            {
                throw CannotAllocateBuffer("{}B of model memory to read a model of {}B were requested", modelSize, modelSize);
            }
            streamMemory = InferenceRuntime::estimateStreamMemory(model);
        }
        const size_t copyCost = (2 * modelSize) + (numThreads * (modelSize + streamMemory));
        const auto sharedCost = [&](size_t streams) { return (3 * modelSize) + (streams * streamMemory); };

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
                const auto streams = numStreams == 0 ? numThreads : std::min<size_t>(numStreams, numThreads);
                fits = tryShared(streams, streams);
                break;
            }
        }
        if (!fits)
        {
            throw CannotAllocateBuffer(
                "model memory for a model of {}B with {} worker threads in {} mode does not fit the model memory budget",
                modelSize,
                numThreads,
                magic_enum::enum_name(mode));
        }
        NES_INFO(
            "MODEL_INFERENCE: mode={}, case={}, streams={}, model={}B, stream memory estimate={}B, worker threads={}, reserved={}B",
            magic_enum::enum_name(mode),
            chosenStreams ? "shared" : "copy",
            chosenStreams.value_or(1),
            modelSize,
            streamMemory,
            numThreads,
            reservation->getBytes());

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
    uint64_t numStreams;
    uint64_t copyMaxSizeInBytes;
    std::vector<InferenceRuntime> wrappers;
    /// Released with the operator.
    std::optional<ModelMemoryReservation> reservation;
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

InferModelPhysicalOperator::InferModelPhysicalOperator(
    CompiledModel model,
    ModelInferenceMode mode,
    uint64_t numStreams,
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
