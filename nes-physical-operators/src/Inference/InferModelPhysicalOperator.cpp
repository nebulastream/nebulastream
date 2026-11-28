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

#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/Record.hpp>
#include <nautilus/function.hpp>
#include <nautilus/std/cstring.h>
#include <InferenceRuntime.hpp>
#include <val_ptr.hpp>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Arena.hpp>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>
#include <Model.hpp>
#include <PhysicalOperator.hpp>
#include <PipelineExecutionContext.hpp>
#include <static.hpp>
#include <val_arith.hpp>

namespace NES::detail
{

/// Per-operator pool of inference runtimes, one per worker thread. Owns the
/// compiled model (for deferred init at setup) and the thread-local runtime
/// vector.
struct ThreadLocalRuntimeWrapper
{
    explicit ThreadLocalRuntimeWrapper(CompiledModel model) : model(std::move(model)) { }

    /// Compiles the runtimes in parallel, one thread each: a compile takes about a second for a large model and runs on
    /// the calling thread only, so compiling them one after another delays the pipeline start by numThreads seconds.
    void setup(size_t numThreads)
    {
        wrappers.clear();
        wrappers.resize(numThreads);
        std::vector<std::exception_ptr> errors(numThreads);
        {
            std::vector<std::jthread> compilers;
            compilers.reserve(numThreads);
            for (size_t i = 0; i < numThreads; ++i)
            {
                compilers.emplace_back(
                    [this, &errors, i]
                    {
                        try
                        {
                            wrappers[i].setup(model);
                        }
                        catch (...)
                        {
                            errors[i] = std::current_exception();
                        }
                    });
            }
        }
        for (const auto& error : errors)
        {
            if (error)
            {
                std::rethrow_exception(error);
            }
        }
    }

    [[nodiscard]] InferenceRuntime& getHandle(WorkerThreadId thread) { return wrappers[thread.getRawValue() % wrappers.size()]; }

    CompiledModel model;
    std::vector<InferenceRuntime> wrappers;
};

}

namespace NES
{

namespace
{

using detail::ThreadLocalRuntimeWrapper;

void setupSessions(ThreadLocalRuntimeWrapper* twl, PipelineExecutionContext* pec)
{
    twl->setup(pec->getNumberOfWorkerThreads());
}

int8_t* getStagingBuffer(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) std::byte* to int8_t* for nautilus pointer arithmetic
    return reinterpret_cast<int8_t*>(twl->getHandle(thread).getStagingBuffer());
}

void setStagedInput(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    auto& runtime = twl->getHandle(thread);
    runtime.setInput(0, runtime.getStagingBuffer(), runtime.getStagingSize());
}

void setInput(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread, uint64_t index, int8_t* data, uint64_t size)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) int8_t* to std::byte*
    twl->getHandle(thread).setInput(index, reinterpret_cast<const std::byte*>(data), size);
}

void infer(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread)
{
    twl->getHandle(thread).infer();
}

int8_t* getOutputData(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread, uint64_t index)
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-pro-type-const-cast) read-only use in generated code
    return const_cast<int8_t*>(reinterpret_cast<const int8_t*>(twl->getHandle(thread).getOutput(index).data()));
}

uint64_t getOutputSize(ThreadLocalRuntimeWrapper* twl, WorkerThreadId thread, uint64_t index)
{
    return twl->getHandle(thread).getOutput(index).size();
}

}

InferModelPhysicalOperator::InferModelPhysicalOperator(
    CompiledModel model,
    std::vector<QualifiedIdentifier> inputFieldNames,
    std::vector<QualifiedIdentifier> outputFieldNames,
    bool varsizedInput,
    bool varsizedOutput)
    : inputFieldNames(std::move(inputFieldNames))
    , outputFieldNames(std::move(outputFieldNames))
    , varsizedInput(varsizedInput)
    , varsizedOutput(varsizedOutput)
{
    threadLocal = std::make_shared<ThreadLocalRuntimeWrapper>(std::move(model));
}

void InferModelPhysicalOperator::setup(ExecutionContext& executionCtx, CompilationContext&) const
{
    nautilus::invoke(setupSessions, nautilus::val<ThreadLocalRuntimeWrapper*>(threadLocal.get()), executionCtx.pipelineContext);
}

void InferModelPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    const auto runtime = nautilus::val<ThreadLocalRuntimeWrapper*>(threadLocal.get());

    if (varsizedInput)
    {
        /// One field per input tensor: its raw bytes, passed without a copy.
        for (nautilus::static_val<size_t> i = 0; i < inputFieldNames.size(); ++i)
        {
            const auto value = record.read(inputFieldNames.at(i));
            const auto data = value.getRawValueAs<VariableSizedData>();
            nautilus::invoke(setInput, runtime, ctx.workerThreadId, nautilus::val<uint64_t>(i), data.getContent(), data.getSize());
        }
    }
    else
    {
        /// One FLOAT32 field per element of the one input tensor.
        const auto inputBuffer = nautilus::invoke(getStagingBuffer, runtime, ctx.workerThreadId);
        for (nautilus::static_val<size_t> i = 0; i < inputFieldNames.size(); ++i)
        {
            const auto value = record.read(inputFieldNames.at(nautilus::static_val<int>(i)));
            const auto memPos = inputBuffer + nautilus::val<uint64_t>(i * sizeof(float));
            value.writeToMemory(memPos);
        }
        nautilus::invoke(setStagedInput, runtime, ctx.workerThreadId);
    }

    nautilus::invoke(infer, runtime, ctx.workerThreadId);

    if (varsizedOutput)
    {
        /// One field per output tensor: a copy of its raw bytes, whose size the model's output shape decides.
        for (nautilus::static_val<size_t> i = 0; i < outputFieldNames.size(); ++i)
        {
            const auto index = nautilus::val<uint64_t>(i);
            const auto size = nautilus::invoke(getOutputSize, runtime, ctx.workerThreadId, index);
            const auto data = nautilus::invoke(getOutputData, runtime, ctx.workerThreadId, index);
            auto output = ctx.pipelineMemoryProvider.arena.allocateVariableSizedData(size);
            nautilus::memcpy(output.getContent(), data, size);
            record.write(outputFieldNames.at(i), VarVal(output));
        }
    }
    else
    {
        const auto outputBuffer = nautilus::invoke(getOutputData, runtime, ctx.workerThreadId, nautilus::val<uint64_t>(0));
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
