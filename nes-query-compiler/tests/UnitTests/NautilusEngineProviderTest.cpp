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

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <numeric>
#include <string>
#include <utility>
#include <vector>

#include <unistd.h>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Pipelines/CompiledExecutablePipelineStage.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/DumpMode.hpp>
#include <Util/ExecutionConfiguration.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <nautilus/Engine.hpp>
#include <nautilus/cache/plugin.hpp>
#include <nautilus/std/cstring.h>
#include <nautilus/val.hpp>
#include <nautilus/val_ptr.hpp>
#include <BaseUnitTest.hpp>
#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <NautilusEngineProvider.hpp>
#include <PhysicalOperator.hpp>
#include <Pipeline.hpp>
#include <ScanPhysicalOperator.hpp>
#include <TestTaskQueue.hpp>

namespace NES
{
namespace
{

class NautilusEngineProviderTest : public Testing::BaseUnitTest
{
public:
    static constexpr uint32_t BUFFER_SIZE = 512;
    static constexpr uint32_t NUMBER_OF_TUPLES = 10;

    static void SetUpTestSuite() { Logger::setupLogging("NautilusEngineProviderTest.log", LogLevel::LOG_DEBUG); }

    /// A pipeline that copies its input. As in a query, its handler has an id that no other pipeline has.
    struct CopyPipeline
    {
        std::shared_ptr<EmitOperatorHandler> handler;
        std::unique_ptr<CompiledExecutablePipelineStage> stage;
    };

    static CopyPipeline createCopyPipeline(std::shared_ptr<const nautilus::engine::NautilusEngine> engine, const DataType::Type fieldType)
    {
        const Schema<QualifiedUnboundField, Ordered> schema{QualifiedUnboundField{Identifier::parse("A_FIELD"), fieldType}};
        const auto bufferRef = LowerSchemaProvider::lowerSchema(BUFFER_SIZE, schema, MemoryLayoutType::ROW_LAYOUT);
        const auto handlerId = getNextOperatorHandlerId();
        auto handler = std::make_shared<EmitOperatorHandler>();

        ScanPhysicalOperator scan{bufferRef, bufferRef->getAllFieldNames()};
        scan.setChild(PhysicalOperator{EmitPhysicalOperator{handlerId, bufferRef}});
        auto pipeline = std::make_shared<Pipeline>(PhysicalOperator{std::move(scan)});
        pipeline->getOperatorHandlers().emplace(handlerId, handler);
        auto handlers = pipeline->getOperatorHandlers();
        return {
            .handler = std::move(handler),
            .stage = std::make_unique<CompiledExecutablePipelineStage>(std::move(pipeline), std::move(handlers), std::move(engine))};
    }

    /// Runs the pipeline on one buffer and expects that it emits a copy of it.
    void expectCopies(const CopyPipeline& pipeline)
    {
        const auto results = std::make_shared<std::vector<std::vector<TupleBuffer>>>(1);
        TestPipelineExecutionContext context{bufferManager, results};
        auto input = bufferManager->getBufferBlocking();
        const auto values = input.getAvailableMemoryArea<uint32_t>().first(NUMBER_OF_TUPLES);
        /// NOLINTNEXTLINE(modernize-use-ranges) std::ranges::iota not yet available in libc++
        std::iota(values.begin(), values.end(), 42U);
        input.setNumberOfTuples(NUMBER_OF_TUPLES);
        input.setSequenceNumber(INITIAL<SequenceNumber>);
        input.setChunkNumber(INITIAL<ChunkNumber>);
        /// More chunks are to come, so the handler has to remember the sequence number.
        input.setLastChunk(false);
        input.setOriginId(INITIAL<OriginId>);
        pipeline.stage->execute(input, context);

        ASSERT_EQ(results->front().size(), 1U);
        const auto& output = results->front().front();
        ASSERT_EQ(output.getNumberOfTuples(), NUMBER_OF_TUPLES);
        for (size_t i = 0; i < NUMBER_OF_TUPLES; ++i)
        {
            EXPECT_EQ(output.getAvailableMemoryArea<uint32_t>()[i], values[i]);
        }
    }

    void start(const CopyPipeline& pipeline)
    {
        TestPipelineExecutionContext context{bufferManager, std::make_shared<std::vector<std::vector<TupleBuffer>>>(1)};
        pipeline.stage->start(context);
    }

    ExecutionConfiguration compiler = ExecutionConfiguration().withExecutionMode(ExecutionConfiguration::ExecutionMode::COMPILER);
    DumpMode noDump{DumpMode::Options::NONE, false};
    std::shared_ptr<BufferManager> bufferManager
        = BufferManager::create(size_t{1024} * 1024, 0.5, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());
};

TEST_F(NautilusEngineProviderTest, PipelinesWithEqualOptionsShareAnEngine)
{
    NautilusEngineProvider provider{{.cache = true}};
    const auto engine = provider.getEngine(compiler, noDump);
    EXPECT_EQ(engine, provider.getEngine(compiler, noDump));
    EXPECT_NE(
        provider.getEngine(compiler.withNautilusInlining(true), noDump), provider.getEngine(compiler.withNautilusInlining(false), noDump));
}

TEST_F(NautilusEngineProviderTest, NoSharedEngineWithoutCache)
{
    NautilusEngineProvider provider{{.cache = false}};
    EXPECT_NE(provider.getEngine(compiler, noDump), provider.getEngine(compiler, noDump));
}

/// Taken over code would not be dumped.
TEST_F(NautilusEngineProviderTest, NoSharedEngineForDumps)
{
    NautilusEngineProvider provider{{.cache = true}};
    const DumpMode dumpToFile{DumpMode::Options::FILE, false};
    EXPECT_NE(provider.getEngine(compiler, dumpToFile), provider.getEngine(compiler, dumpToFile));
}

TEST_F(NautilusEngineProviderTest, InterpretedPipelinesDoNotShareAnEngine)
{
    NautilusEngineProvider provider{{.cache = true}};
    const auto interpreter = ExecutionConfiguration().withExecutionMode(ExecutionConfiguration::ExecutionMode::INTERPRETER);
    const auto engine = provider.getEngine(interpreter, noDump);
    EXPECT_FALSE(engine->isCompiled());
    EXPECT_NE(engine, provider.getEngine(interpreter, noDump));

    const auto pipeline = createCopyPipeline(engine, DataType::Type::UINT32);
    start(pipeline);
    expectCopies(pipeline);
}

/// Two instances of a pipeline differ in the ids and the addresses of their operator handlers. The id must not get into the compiled code,
/// and the code has to be linked with the address of the own handler.
TEST_F(NautilusEngineProviderTest, EqualPipelinesShareCodeButNotState)
{
    NautilusEngineProvider provider{{.cache = true}};
    const auto engine = provider.getEngine(compiler, noDump);
    const auto first = createCopyPipeline(engine, DataType::Type::UINT32);
    const auto second = createCopyPipeline(engine, DataType::Type::UINT32);
    start(first);
    start(second);

    const auto counters = nautilus::cache::counters(engine->getCompiler());
    EXPECT_EQ(counters.requests, 2U);
    EXPECT_EQ(counters.structuralHits, 1U);

    expectCopies(first);
    EXPECT_EQ(first.handler->sequenceStates.rlock()->size(), 1U);
    EXPECT_EQ(second.handler->sequenceStates.rlock()->size(), 0U);
    expectCopies(second);
    EXPECT_EQ(second.handler->sequenceStates.rlock()->size(), 1U);
}

/// The code outlives the pipeline that it was compiled for.
TEST_F(NautilusEngineProviderTest, PipelineTakesOverCodeOfDestroyedPipeline)
{
    NautilusEngineProvider provider{{.cache = true}};
    const auto engine = provider.getEngine(compiler, noDump);
    {
        const auto first = createCopyPipeline(engine, DataType::Type::UINT32);
        start(first);
        expectCopies(first);
    }
    const auto second = createCopyPipeline(engine, DataType::Type::UINT32);
    start(second);
    EXPECT_EQ(nautilus::cache::counters(engine->getCompiler()).structuralHits, 1U);
    expectCopies(second);
}

/// Two providers stand for two runs of the worker.
TEST_F(NautilusEngineProviderTest, PipelineTakesOverCodeFromDirectory)
{
#ifndef __linux__
    GTEST_SKIP() << "nautilus stores native code on Linux only";
#endif
    const auto directory = std::filesystem::temp_directory_path() / fmt::format("nautilus-cache-test-{}", getpid());
    const NautilusEngineProvider::Settings settings{.cache = true, .cacheDirectory = directory};
    {
        NautilusEngineProvider provider{settings};
        const auto engine = provider.getEngine(compiler, noDump);
        const auto pipeline = createCopyPipeline(engine, DataType::Type::UINT32);
        start(pipeline);
        expectCopies(pipeline);
        EXPECT_EQ(nautilus::cache::counters(engine->getCompiler()).structuralHits, 0U);
    }
    {
        NautilusEngineProvider provider{settings};
        const auto engine = provider.getEngine(compiler, noDump);
        const auto pipeline = createCopyPipeline(engine, DataType::Type::UINT32);
        start(pipeline);
        expectCopies(pipeline);
        EXPECT_EQ(nautilus::cache::counters(engine->getCompiler()).structuralHits, 1U);
    }
    std::filesystem::remove_all(directory);
}

/// nautilus replaces calls of these functions by code of its own, and only stores the result if the functions have a name.
TEST_F(NautilusEngineProviderTest, CodeWithMemoryFunctionsIsTakenOverFromDirectory)
{
#ifndef __linux__
    GTEST_SKIP() << "nautilus stores native code on Linux only";
#endif
    const auto directory = std::filesystem::temp_directory_path() / fmt::format("nautilus-cache-test-memory-{}", getpid());
    for (const uint64_t expectedHits : {0, 1})
    {
        NautilusEngineProvider provider{{.cache = true, .cacheDirectory = directory}};
        const auto engine = provider.getEngine(compiler, noDump);
        const auto clearAndCopy = engine->registerFunction(
            std::function(
                [](nautilus::val<int8_t*> to, nautilus::val<int8_t*> from, nautilus::val<uint64_t> size) -> nautilus::val<int32_t>
                {
                    nautilus::memset(to, 0, size);
                    nautilus::memcpy(to, from, size);
                    return nautilus::memcmp(to, from, size);
                }));
        std::array<int8_t, 4> from{1, 2, 3, 4};
        std::array<int8_t, 4> to{};
        EXPECT_EQ(clearAndCopy(to.data(), from.data(), from.size()), 0);
        EXPECT_EQ(to, from);
        EXPECT_EQ(nautilus::cache::counters(engine->getCompiler()).structuralHits, expectedHits);
    }
    std::filesystem::remove_all(directory);
}

TEST_F(NautilusEngineProviderTest, DifferentPipelinesDoNotShareCode)
{
    NautilusEngineProvider provider{{.cache = true}};
    const auto engine = provider.getEngine(compiler, noDump);
    start(createCopyPipeline(engine, DataType::Type::UINT32));
    start(createCopyPipeline(engine, DataType::Type::UINT64));

    const auto counters = nautilus::cache::counters(engine->getCompiler());
    EXPECT_EQ(counters.requests, 2U);
    EXPECT_EQ(counters.structuralHits, 0U);
}

}
}
