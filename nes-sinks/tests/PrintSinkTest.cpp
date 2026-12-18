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

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <sstream>
#include <streambuf>
#include <string>
#include <unordered_map>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/PrintSink.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{
namespace
{
/// Accepts every write and fails on flush, like std::cout on a closed pipe.
class FailingStreamBuffer final : public std::stringbuf
{
protected:
    int sync() override { return -1; }
};

/// Routes std::cout, which the PrintSink writes to, into the given buffer for the lifetime of the object.
class CoutRedirect
{
public:
    explicit CoutRedirect(std::streambuf* replacement) : original{std::cout.rdbuf(replacement)} { }

    ~CoutRedirect()
    {
        std::cout.rdbuf(original);
        std::cout.clear();
    }

    CoutRedirect(const CoutRedirect&) = delete;
    CoutRedirect& operator=(const CoutRedirect&) = delete;
    CoutRedirect(CoutRedirect&&) = delete;
    CoutRedirect& operator=(CoutRedirect&&) = delete;

private:
    std::streambuf* original;
};

/// The PrintSink does not use its PipelineExecutionContext, so every member that would have to produce something fails loudly.
class UnusedPipelineExecutionContext final : public PipelineExecutionContext
{
public:
    bool emitBuffer(const TupleBuffer&, ContinuationPolicy) override { unexpectedCall(); }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { unexpectedCall(); }

    TupleBuffer allocateTupleBuffer() override { unexpectedCall(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { unexpectedCall(); }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { unexpectedCall(); }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { unexpectedCall(); }

    [[nodiscard]] PipelineId getPipelineId() const override { unexpectedCall(); }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { unexpectedCall(); }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>&) override { unexpectedCall(); }

private:
    [[noreturn]] static void unexpectedCall()
    {
        INVARIANT(false, "The PrintSink must not use its PipelineExecutionContext");
        std::unreachable();
    }
};

class PrintSinkTest : public Testing::BaseUnitTest
{
protected:
    static constexpr uint32_t BUFFER_SIZE = 4096;
    static constexpr size_t NUMBER_OF_BUFFERS = 16;
    std::shared_ptr<BufferManager> bufferManager = BufferManager::create(
        BUFFER_SIZE * NUMBER_OF_BUFFERS, 0.0, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    UnusedPipelineExecutionContext context;

    TupleBuffer makeContentBuffer(const std::string& content) const
    {
        auto buffer = bufferManager->getBufferBlocking();
        std::ranges::copy(content, buffer.getAvailableMemoryArea<char>().begin());
        buffer.setNumberOfTuples(content.size());
        return buffer;
    }
};

TEST_F(PrintSinkTest, ExecuteWritesTheBufferContent)
{
    std::stringbuf captured;
    const CoutRedirect redirect{&captured};
    PrintSink sink{PrintSinkConfig{.ingestion = 0}};

    sink.execute(makeContentBuffer("1,2,3\n"), context);

    EXPECT_EQ(captured.str(), "1,2,3\n");
}

TEST_F(PrintSinkTest, ExecuteThrowsWhenTheOutputStreamFails)
{
    FailingStreamBuffer failing;
    const CoutRedirect redirect{&failing};
    PrintSink sink{PrintSinkConfig{.ingestion = 0}};

    ASSERT_EXCEPTION_ERRORCODE(sink.execute(makeContentBuffer("1,2,3\n"), context), ErrorCode::CannotWriteToSink);
}

}
}
