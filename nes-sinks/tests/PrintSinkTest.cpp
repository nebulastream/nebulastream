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
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{
namespace
{
class StubPipelineContext final : public PipelineExecutionContext
{
public:
    explicit StubPipelineContext(std::shared_ptr<AbstractBufferProvider> bufferManager) : bufferManager(std::move(bufferManager)) { }

    bool emitBuffer(const TupleBuffer&, ContinuationPolicy) override { return false; }

    void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { }

    TupleBuffer allocateTupleBuffer() override { return bufferManager->getBufferBlocking(); }

    [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return INITIAL<WorkerThreadId>; }

    [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return 1; }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return bufferManager; }

    [[nodiscard]] PipelineId getPipelineId() const override { return PipelineId(1); }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { return operatorHandlers; }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>&) override { }

private:
    std::shared_ptr<AbstractBufferProvider> bufferManager;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> operatorHandlers;
};

/// Rejects every write, like a closed pipe does.
class FailingStreamBuffer final : public std::streambuf
{
protected:
    int_type overflow(int_type) override { return traits_type::eof(); }

    std::streamsize xsputn(const char*, std::streamsize) override { return 0; }
};

/// Routes std::cout, which the PrintSink writes to, into the given buffer for the lifetime of the object.
class CoutRedirect
{
public:
    explicit CoutRedirect(std::streambuf* replacement) : original(std::cout.rdbuf(replacement)) { }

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

class PrintSinkTest : public testing::Test
{
protected:
    static constexpr uint32_t BUFFER_SIZE = 4096;
    static constexpr size_t NUMBER_OF_BUFFERS = 16;
    std::shared_ptr<BufferManager> bufferManager = BufferManager::create(
        BUFFER_SIZE * NUMBER_OF_BUFFERS, 0.0, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    StubPipelineContext context{bufferManager};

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

    try
    {
        sink.execute(makeContentBuffer("1,2,3\n"), context);
        FAIL() << "execute must throw when the output stream fails";
    }
    catch (const Exception& exception)
    {
        EXPECT_EQ(exception.code(), ErrorCode::CannotWriteToSink);
    }
}

}
}
