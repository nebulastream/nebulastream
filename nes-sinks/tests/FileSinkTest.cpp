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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <Configurations/ConfigLiteral.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/FileSink.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

namespace NES
{
namespace
{
constexpr auto FULL_DEVICE = "/dev/full";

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

    [[nodiscard]] PipelineId getPipelineId() const override { return PipelineId{1}; }

    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override { return operatorHandlers; }

    void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>&) override { }

private:
    std::shared_ptr<AbstractBufferProvider> bufferManager;
    std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> operatorHandlers;
};

class FileSinkTest : public Testing::BaseUnitTest
{
protected:
    static constexpr uint32_t BUFFER_SIZE = 4096;
    static constexpr size_t NUMBER_OF_BUFFERS = 256;
    std::shared_ptr<BufferManager> bufferManager = BufferManager::create(
        BUFFER_SIZE * NUMBER_OF_BUFFERS, 0.0, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
    StubPipelineContext context{bufferManager};

    void SetUp() override
    {
        BaseUnitTest::SetUp();
        if (!std::filesystem::exists(FULL_DEVICE))
        {
            GTEST_SKIP() << FULL_DEVICE << " is not available";
        }
    }

    static SinkDescriptor makeDescriptor()
    {
        const auto configSchema = SinkConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV"));
        if (!configSchema)
        {
            throw std::runtime_error("no config schema for the File sink");
        }
        const Schema<LiteralConfigValue, Ordered> values{
            LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
            LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
            LiteralConfigValue{QualifiedIdentifier::parse("OUTPUT_FORMATTER.TYPE"), "CSV"}};
        auto resolved = configSchema->resolveConfigs(values);
        if (!resolved)
        {
            throw std::runtime_error("cannot resolve the File sink config");
        }
        auto [general, unusedSchema, plugin, formatter] = std::move(*resolved);
        /// The FileSink constructor requires an ordered schema, which the resolved config does not carry without a SCHEMA field.
        const AnonymousSinkSchema orderedSchema = std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(
            Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("id"), DataType::Type::UINT64}});
        return SinkDescriptor::createAnonymous(INITIAL_SINK_ID, orderedSchema, std::move(general), std::move(plugin), std::move(formatter));
    }

    TupleBuffer makeContentBuffer() const
    {
        auto buffer = bufferManager->getBufferBlocking();
        buffer.setNumberOfTuples(buffer.getBufferSize());
        return buffer;
    }
};

TEST_F(FileSinkTest, ExecuteThrowsWhenWriteFails)
{
    /// Without append mode the sink removes an existing file before it opens it, and a test running as root would delete the device.
    FileSink sink{FileSinkConfig{.filePath = FULL_DEVICE, .append = true}, makeDescriptor()};

    sink.start(context);
    ASSERT_EXCEPTION_ERRORCODE(sink.execute(makeContentBuffer(), context), ErrorCode::CannotWriteToSink);
}

TEST_F(FileSinkTest, StopThrowsWhenFlushFails)
{
    /// Without append mode the sink removes an existing file before it opens it, and a test running as root would delete the device.
    FileSink sink{FileSinkConfig{.filePath = FULL_DEVICE, .append = true}, makeDescriptor()};

    sink.start(context);
    ASSERT_EXCEPTION_ERRORCODE(sink.stop(context), ErrorCode::CannotWriteToSink);
}

TEST_F(FileSinkTest, StopWithoutStartDoesNotThrow)
{
    FileSink sink{FileSinkConfig{.filePath = "/dev/null", .append = true}, makeDescriptor()};

    EXPECT_NO_THROW(sink.stop(context));
}

}
}
