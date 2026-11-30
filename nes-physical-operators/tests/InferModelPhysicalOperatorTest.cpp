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

#include <EmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <InferModelPhysicalOperator.hpp>
#include <Inference.hpp>
#include <Model.hpp>
#include <PhysicalOperator.hpp>
#include <ScanPhysicalOperator.hpp>

#include <barrier>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <expected>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Pipelines/CompiledExecutablePipelineStage.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/ModelMemoryReservation.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/ModelInferenceMode.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <folly/Synchronized.h>
#include <gtest/gtest.h>
#include <magic_enum/magic_enum.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <Pipeline.hpp>
#include <PipelineExecutionContext.hpp>
#include <TestTupleBuffer.hpp>
#include <options.hpp>

namespace NES
{

constexpr size_t bufferSize = 8192;
constexpr uint32_t NUMBER_OF_POOLED_BUFFERS = 200;
constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
constexpr double UNPOOLED_MEMORY_FRACTION = 0.9;
constexpr size_t TOTAL_MEMORY_IN_BYTES = 10 * static_cast<size_t>(NUMBER_OF_POOLED_BUFFERS) * bufferSize;

class InferModelPhysicalOperatorTest : public Testing::BaseUnitTest
{
    /// NOLINTBEGIN(readability-magic-numbers, readability-identifier-length, bugprone-unchecked-optional-access, fuchsia-default-arguments-declarations)
protected:
    struct MockedPipelineContext final : PipelineExecutionContext
    {
        bool emitBuffer(const TupleBuffer& buffer, ContinuationPolicy) override
        {
            buffers.wlock()->emplace_back(buffer);
            return true;
        }

        TupleBuffer allocateTupleBuffer() override { return bufferManager->getBufferBlocking(); }

        [[nodiscard]] WorkerThreadId getWorkerThreadId() const override { return threadId; }

        [[nodiscard]] uint64_t getNumberOfWorkerThreads() const override { return numWorkerThreads; }

        [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferManager() const override { return bufferManager; }

        [[nodiscard]] PipelineId getPipelineId() const override { return PipelineId(1); }

        std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& getOperatorHandlers() override
        {
            return *operatorHandlers;
        }

        void setOperatorHandlers(std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& opHandlers) override
        {
            operatorHandlers = &opHandlers;
        }

        void repeatTask(const TupleBuffer&, std::chrono::milliseconds) override { INVARIANT(false, "This function should not be called"); }

        ///NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members) lifetime is ensured by the fixture
        folly::Synchronized<std::vector<TupleBuffer>>& buffers;
        std::shared_ptr<BufferManager> bufferManager;
        std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>* operatorHandlers = nullptr;
        WorkerThreadId threadId = INITIAL<WorkerThreadId>;
        uint64_t numWorkerThreads = 1;

        MockedPipelineContext(
            folly::Synchronized<std::vector<TupleBuffer>>& buffers,
            std::shared_ptr<BufferManager> bufferManager,
            WorkerThreadId threadId = INITIAL<WorkerThreadId>,
            uint64_t numWorkerThreads = 1)
            : buffers(buffers), bufferManager(std::move(bufferManager)), threadId(threadId), numWorkerThreads(numWorkerThreads)
        {
        }
    };

    /// Result of createInferencePipeline — everything needed to run the pipeline.
    struct InferencePipeline
    {
        std::shared_ptr<Pipeline> pipeline;
        std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> handlers;
    };

public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("InferModelPhysicalOperatorTest.log", LogLevel::LOG_DEBUG);
        NES_DEBUG("Setup InferModelPhysicalOperatorTest test class.");

        const std::string base = std::string(INFERENCE_TEST_DATA) + "/";

        const auto importAndCompile = [](const std::string& path) -> std::expected<CompiledModel, std::string>
        {
            auto imported = NES::importModel(path);
            if (!imported)
            {
                return std::unexpected(imported.error().message);
            }
            auto compiled = NES::compileModel(*imported);
            if (!compiled)
            {
                return std::unexpected(compiled.error().message);
            }
            return std::move(*compiled);
        };

        auto identityResult = importAndCompile(base + "tiny_identity.onnx");
        if (!identityResult.has_value())
        {
            NES_WARNING("Identity model unavailable for InferModelPhysicalOperatorTest: {}", identityResult.error());
        }
        else
        {
            identityModel = std::move(*identityResult);
        }

        auto reductionResult = importAndCompile(base + "tiny_reduction.onnx");
        if (!reductionResult.has_value())
        {
            NES_WARNING("Reduction model unavailable for InferModelPhysicalOperatorTest: {}", reductionResult.error());
        }
        else
        {
            reductionModel = std::move(*reductionResult);
        }

        auto expansionResult = importAndCompile(base + "tiny_expansion.onnx");
        if (!expansionResult.has_value())
        {
            NES_WARNING("Expansion model unavailable for InferModelPhysicalOperatorTest: {}", expansionResult.error());
        }
        else
        {
            expansionModel = std::move(*expansionResult);
        }
    }

    void SetUp() override { BaseUnitTest::SetUp(); }

    static std::string packFloatsToVarsized(const std::vector<float>& floats)
    {
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) float-to-byte packing
        const char* rawData = reinterpret_cast<const char*>(floats.data());
        return {rawData, floats.size() * sizeof(float)};
    }

    /// NOLINTNEXTLINE(fuchsia-default-arguments-declarations) test convenience default
    static std::vector<float> makeFloats(size_t count, float startValue = 1.0F)
    {
        std::vector<float> vec(count);
        /// NOLINTNEXTLINE(modernize-use-ranges) std::ranges::iota not yet available in libc++
        std::iota(vec.begin(), vec.end(), startValue);
        return vec;
    }

    static std::vector<std::string> makeOutputFieldNames(size_t count)
    {
        std::vector<std::string> names;
        names.reserve(count);
        for (size_t i = 0; i < count; ++i)
        {
            names.push_back("out_" + std::to_string(i));
        }
        return names;
    }

    using TestSchema = Schema<UnqualifiedUnboundField, Ordered>;

    static UnqualifiedUnboundField makeField(std::string_view name, DataType::Type type)
    {
        return UnqualifiedUnboundField{Identifier::parse(std::string{name}), DataType{type, DataType::NULLABLE::NOT_NULLABLE}};
    }

    static std::vector<QualifiedIdentifier> toIdLists(const std::vector<std::string>& names)
    {
        return names | std::views::transform([](const std::string& n) { return QualifiedIdentifier::tryParse(n).value(); })
            | std::ranges::to<std::vector>();
    }

    static std::vector<QualifiedIdentifier> toIdLists(const TestSchema& schema)
    {
        return schema
            | std::views::transform([](const UnqualifiedUnboundField& f)
                                    { return static_cast<QualifiedIdentifier>(f.getFullyQualifiedName()); })
            | std::ranges::to<std::vector>();
    }

    /// Builds the input/output schemas for a VARSIZED-input inference test.
    static std::pair<TestSchema, TestSchema> makeSchemas(const std::vector<std::string>& outputFieldNames)
    {
        auto inputSchema = std::vector{makeField("input_blob", DataType::Type::VARSIZED)} | std::ranges::to<TestSchema>();

        std::vector<UnqualifiedUnboundField> outputFields;
        outputFields.push_back(makeField("input_blob", DataType::Type::VARSIZED));
        for (const auto& name : outputFieldNames)
        {
            outputFields.push_back(makeField(name, DataType::Type::FLOAT32));
        }
        auto outputSchema = std::move(outputFields) | std::ranges::to<TestSchema>();
        return {std::move(inputSchema), std::move(outputSchema)};
    }

    /// Creates a Scan -> InferModel -> Emit pipeline with the given model and schemas.
    static InferencePipeline createInferencePipeline(
        const NES::CompiledModel& model,
        const TestSchema& inputSchema,
        const TestSchema& outputSchema,
        const std::vector<std::string>& inputFieldNames,
        const std::vector<std::string>& outputFieldNames,
        bool varsizedInput,
        bool varsizedOutput,
        ModelInferenceMode mode = ModelInferenceMode::COPY, /// NOLINT(fuchsia-default-arguments-declarations)
        std::optional<uint64_t> numStreams = std::nullopt) /// NOLINT(fuchsia-default-arguments-declarations)
    {
        auto inputBufRef = LowerSchemaProvider::lowerSchema(bufferSize, inputSchema, MemoryLayoutType::ROW_LAYOUT);
        auto outputBufRef = LowerSchemaProvider::lowerSchema(bufferSize, outputSchema, MemoryLayoutType::ROW_LAYOUT);

        ScanPhysicalOperator scan(inputBufRef, toIdLists(inputSchema));
        InferModelPhysicalOperator inferModel(
            model,
            mode,
            numStreams,
            std::numeric_limits<uint64_t>::max(),
            toIdLists(inputFieldNames),
            toIdLists(outputFieldNames),
            varsizedInput,
            varsizedOutput);
        const EmitPhysicalOperator emit(OperatorHandlerId(1), outputBufRef);

        inferModel.setChild(PhysicalOperator(emit));
        scan.setChild(PhysicalOperator(inferModel));

        auto pipeline = std::make_shared<Pipeline>(PhysicalOperator(scan));

        std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>> handlers;
        handlers[OperatorHandlerId(1)] = std::make_shared<EmitOperatorHandler>();

        return {.pipeline = std::move(pipeline), .handlers = std::move(handlers)};
    }

    /// Creates an input TupleBuffer with VARSIZED records, each containing packed floats.
    static TupleBuffer createInputBuffer(const TestSchema& inputSchema, const std::vector<std::vector<float>>& recordFloats)
    {
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        auto tupleBuffer = bufMgr->getBufferBlocking();
        tupleBuffer.setSequenceNumber(SequenceNumber(1));
        tupleBuffer.setChunkNumber(ChunkNumber(1));
        tupleBuffer.setLastChunk(true);
        tupleBuffer.setOriginId(INITIAL<OriginId>);

        Testing::TestTupleBuffer ttb(inputSchema);
        auto view = ttb.open(tupleBuffer, bufMgr.get());
        for (const auto& floats : recordFloats)
        {
            view.append(packFloatsToVarsized(floats));
        }
        return tupleBuffer;
    }

    static inline std::optional<NES::CompiledModel> identityModel;
    static inline std::optional<NES::CompiledModel> reductionModel;
    static inline std::optional<NES::CompiledModel> expansionModel;
};

/// Identity model with 1 record of 100 floats. Output matches input. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, IdentityModelCorrectness)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    auto inputBuffer = createInputBuffer(inputSchema, {makeFloats(numFloats)});

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers]
            = createInferencePipeline(*identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                for (size_t i = 0; i < numFloats; ++i)
                {
                    EXPECT_NEAR(view[row]["out_" + std::to_string(i)].as<float>(), static_cast<float>(i + 1), 1e-5F)
                        << "Field out_" << i << " mismatch (compiled=" << compiled << ")";
                }
                ++totalRecords;
            }
        }
        EXPECT_EQ(totalRecords, 1U) << "(compiled=" << compiled << ")";
    }
}

/// Reduction model (100->10) with 1 record. Outputs are zeros. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, ReductionModelCorrectness)
{
    if (!reductionModel.has_value())
    {
        GTEST_SKIP() << "Reduction model unavailable in this environment";
    }
    constexpr size_t numOutputFloats = 10;
    const auto outputFieldNames = makeOutputFieldNames(numOutputFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    auto inputBuffer = createInputBuffer(inputSchema, {makeFloats(100)});

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers]
            = createInferencePipeline(*reductionModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                for (size_t i = 0; i < numOutputFloats; ++i)
                {
                    EXPECT_NEAR(view[row]["out_" + std::to_string(i)].as<float>(), 0.0F, 1e-5F)
                        << "Field out_" << i << " expected zero (compiled=" << compiled << ")";
                }
                ++totalRecords;
            }
        }
        EXPECT_EQ(totalRecords, 1U) << "(compiled=" << compiled << ")";
    }
}

/// Expansion model (10->100) with 1 record. Outputs are zeros. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, ExpansionModelCorrectness)
{
    if (!expansionModel.has_value())
    {
        GTEST_SKIP() << "Expansion model unavailable in this environment";
    }
    constexpr size_t numOutputFloats = 100;
    const auto outputFieldNames = makeOutputFieldNames(numOutputFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    auto inputBuffer = createInputBuffer(inputSchema, {makeFloats(10)});

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers]
            = createInferencePipeline(*expansionModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                for (size_t i = 0; i < numOutputFloats; ++i)
                {
                    EXPECT_NEAR(view[row]["out_" + std::to_string(i)].as<float>(), 0.0F, 1e-5F)
                        << "Field out_" << i << " expected zero (compiled=" << compiled << ")";
                }
                ++totalRecords;
            }
        }
        EXPECT_EQ(totalRecords, 1U) << "(compiled=" << compiled << ")";
    }
}

/// Identity model with 5 records per buffer. Per-record correctness. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, MultiRecordIdentity)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr size_t numRecords = 5;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);

    std::vector<std::vector<float>> inputs;
    inputs.reserve(numRecords);
    for (size_t row = 0; row < numRecords; ++row)
    {
        inputs.push_back(makeFloats(numFloats, static_cast<float>((row * numFloats) + 1)));
    }
    auto inputBuffer = createInputBuffer(inputSchema, inputs);

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers]
            = createInferencePipeline(*identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                for (size_t i = 0; i < numFloats; ++i)
                {
                    const auto expected = static_cast<float>((totalRecords * numFloats) + i + 1);
                    EXPECT_NEAR(view[row]["out_" + std::to_string(i)].as<float>(), expected, 1e-5F)
                        << "Record " << totalRecords << " field out_" << i << " (compiled=" << compiled << ")";
                }
                ++totalRecords;
            }
        }
        EXPECT_EQ(totalRecords, numRecords) << "(compiled=" << compiled << ")";
    }
}

/// Zero-record buffer produces zero output records. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, ZeroRecordBuffer)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    auto inputBuffer = createInputBuffer(inputSchema, {});

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers]
            = createInferencePipeline(*identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            totalRecords += view.getNumberOfTuples();
        }
        EXPECT_EQ(totalRecords, 0U) << "(compiled=" << compiled << ")";
    }
}

/// 8 threads, 200 buffers each, shared compiled pipeline. Verifies correctness under concurrency in every mode.
TEST_F(InferModelPhysicalOperatorTest, ConcurrentStressTest)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr size_t numThreads = 8;
    constexpr size_t buffersPerThread = 200;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);

    /// COPY: one compiled model per thread. SHARED: all threads share one, unset = one stream per thread, 1 = the threads
    /// take turns, 3 = fewer streams than threads. THROUGHPUT and MEMORY choose one of these (unbounded budget).
    for (const auto& [mode, numStreams] : std::vector<std::pair<ModelInferenceMode, std::optional<uint64_t>>>{
             {ModelInferenceMode::COPY, std::nullopt},
             {ModelInferenceMode::SHARED, std::nullopt},
             {ModelInferenceMode::SHARED, 1},
             {ModelInferenceMode::SHARED, 3},
             {ModelInferenceMode::THROUGHPUT, std::nullopt},
             {ModelInferenceMode::MEMORY, std::nullopt}})
    {
        const auto streamsName = fmt::format("{} {}", magic_enum::enum_name(mode), numStreams.value_or(0));
        /// Single shared pipeline
        auto [pipeline, handlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, mode, numStreams);

        nautilus::engine::Options options;
        options.setOption("engine.Compilation", true);
        options.setOption("engine.backend", std::string("mlir"));
        CompiledExecutablePipelineStage stage(pipeline, handlers, options);

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(numThreads * buffersPerThread * 2);
        auto bufMgr = BufferManager::create(
            10 * static_cast<size_t>(numThreads) * buffersPerThread * 4 * bufferSize,
            UNPOOLED_MEMORY_FRACTION,
            BUFFER_ALIGNMENT,
            bufferSize,
            std::make_shared<NesDefaultMemoryAllocator>());

        {
            MockedPipelineContext startPec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, static_cast<uint64_t>(numThreads)};
            stage.start(startPec);
        }

        const auto inputFloats = makeFloats(numFloats);

        /// Pre-create input buffers with unique sequence numbers
        std::vector<std::vector<TupleBuffer>> threadInputBuffers(numThreads);
        for (size_t tid = 0; tid < numThreads; ++tid)
        {
            threadInputBuffers[tid].reserve(buffersPerThread);
            for (size_t buf = 0; buf < buffersPerThread; ++buf)
            {
                auto inputBuf = createInputBuffer(inputSchema, {inputFloats});
                inputBuf.setSequenceNumber(SequenceNumber((tid * buffersPerThread) + buf + 1));
                inputBuf.setChunkNumber(INITIAL_CHUNK_NUMBER);
                inputBuf.setLastChunk(true);
                inputBuf.setOriginId(INITIAL<OriginId>);
                threadInputBuffers[tid].push_back(std::move(inputBuf));
            }
        }

        std::barrier<> startBarrier(static_cast<int>(numThreads) + 1);
        std::vector<std::jthread> threads;
        threads.reserve(numThreads);

        for (size_t tid = 0; tid < numThreads; ++tid)
        {
            threads.emplace_back(
                [tid, &threadInputBuffers, &stage, &emittedBuffers, &bufMgr, &startBarrier]()
                {
                    MockedPipelineContext threadPec{emittedBuffers, bufMgr, WorkerThreadId(tid), static_cast<uint64_t>(numThreads)};
                    startBarrier.arrive_and_wait();
                    for (auto& inputBuf : threadInputBuffers[tid])
                    {
                        stage.execute(inputBuf, threadPec);
                    }
                });
        }

        startBarrier.arrive_and_wait();
        threads.clear();

        {
            MockedPipelineContext stopPec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, static_cast<uint64_t>(numThreads)};
            stage.stop(stopPec);
        }

        const size_t expectedTotalRecords = numThreads * buffersPerThread;
        size_t totalRecords = 0;
        size_t correctRecords = 0;

        auto outputBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : outputBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                bool recordCorrect = true;
                for (size_t i = 0; i < numFloats; ++i)
                {
                    if (std::abs(view[row]["out_" + std::to_string(i)].as<float>() - static_cast<float>(i + 1)) > 1e-5F)
                    {
                        recordCorrect = false;
                        break;
                    }
                }
                if (recordCorrect)
                {
                    ++correctRecords;
                }
                ++totalRecords;
            }
        }

        EXPECT_EQ(totalRecords, expectedTotalRecords)
            << "Expected " << expectedTotalRecords << " total output records (streams=" << streamsName << ")";
        EXPECT_EQ(correctRecords, expectedTotalRecords)
            << "All output records should match identity model input (streams=" << streamsName << ")";
    }
}

/// The mode and the model memory budget decide copy vs shared and the streams; the reservation lives as long as the operator.
TEST_F(InferModelPhysicalOperatorTest, ModelMemoryBudgetChoosesCase)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr uint64_t numThreads = 8;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);

    /// Bytes reserved after setup, nullopt if the setup failed for lack of model memory. Checks the release on destruction.
    const auto reservedAfterSetup
        = [&](ModelInferenceMode mode, std::optional<uint64_t> numStreams, size_t modelMemoryInBytes) -> std::optional<size_t>
    {
        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES,
            UNPOOLED_MEMORY_FRACTION,
            BUFFER_ALIGNMENT,
            bufferSize,
            std::make_shared<NesDefaultMemoryAllocator>(),
            modelMemoryInBytes);
        std::optional<size_t> reserved;
        {
            auto [pipeline, handlers] = createInferencePipeline(
                *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, mode, numStreams);
            nautilus::engine::Options options;
            options.setOption("engine.Compilation", false);
            CompiledExecutablePipelineStage stage(pipeline, handlers, options);
            MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
            try
            {
                stage.start(pec);
            }
            catch (const Exception& exception)
            {
                EXPECT_EQ(exception.code(), ErrorCode::CannotAllocateBuffer) << exception.what();
                return std::nullopt;
            }
            reserved = bufMgr->getReservedModelMemory();
            stage.stop(pec);
        }
        EXPECT_EQ(bufMgr->getReservedModelMemory(), 0U) << "reservation not released with the operator";
        return reserved;
    };
    constexpr auto unbounded = std::numeric_limits<size_t>::max();

    const auto copyCost = reservedAfterSetup(ModelInferenceMode::COPY, std::nullopt, unbounded);
    const auto sharedAllCost = reservedAfterSetup(ModelInferenceMode::SHARED, std::nullopt, unbounded);
    const auto sharedOneCost = reservedAfterSetup(ModelInferenceMode::SHARED, 1, unbounded);
    ASSERT_TRUE(copyCost && sharedAllCost && sharedOneCost);
    EXPECT_GT(*copyCost, *sharedAllCost);
    EXPECT_GE(*sharedAllCost, *sharedOneCost);
    EXPECT_GT(*sharedOneCost, 0U);

    /// Streams are capped at the worker threads.
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::SHARED, 100, unbounded), sharedAllCost);
    /// THROUGHPUT copies when the copies fit, else shares with the most streams that fit, else fails.
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::THROUGHPUT, std::nullopt, unbounded), copyCost);
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::THROUGHPUT, std::nullopt, *copyCost - 1), sharedAllCost);
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::THROUGHPUT, std::nullopt, *sharedOneCost - 1), std::nullopt);
    /// COPY and SHARED do not fall back.
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::COPY, std::nullopt, *copyCost - 1), std::nullopt);
    EXPECT_EQ(reservedAfterSetup(ModelInferenceMode::SHARED, std::nullopt, *sharedAllCost - 1), std::nullopt);
    /// MEMORY never copies.
    const auto memoryCost = reservedAfterSetup(ModelInferenceMode::MEMORY, std::nullopt, unbounded);
    ASSERT_TRUE(memoryCost.has_value());
    EXPECT_GE(*memoryCost, *sharedOneCost);
    EXPECT_LE(*memoryCost, *sharedAllCost);
}

/// Operators decide one after another. If the first copies, a second one may not fit at all, although both would fit
/// shared. The second setup must fail with CannotAllocateBuffer and leave the first operator's reservation intact.
/// Both use the same model, so the second only needs its own part: payload and parsed model are already reserved.
TEST_F(InferModelPhysicalOperatorTest, LaterOperatorDoesNotFitAfterEarlierCopies)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr uint64_t numThreads = 8;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);

    const auto reservedAlone = [&](ModelInferenceMode mode, std::optional<uint64_t> numStreams)
    {
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        auto [pipeline, handlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, mode, numStreams);
        CompiledExecutablePipelineStage stage(pipeline, handlers, options);
        MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
        stage.start(pec);
        const auto reserved = bufMgr->getReservedModelMemory();
        stage.stop(pec);
        return reserved;
    };
    const auto copyCost = reservedAlone(ModelInferenceMode::COPY, std::nullopt);
    const auto sharedOneCost = reservedAlone(ModelInferenceMode::SHARED, 1);
    const auto& backendModel = identityModel->getBackendModel();
    const auto payloadAndParsed = 2 * (backendModel.modelGraph.size + backendModel.modelWeights.size);
    const auto ownSharedOneCost = sharedOneCost - payloadAndParsed;

    /// Copy <= budget < Copy + own part of Shared(1), while both fit shared: payload and parsed model + 2 own parts.
    const auto budget = copyCost + ownSharedOneCost - 1;
    ASSERT_LE(payloadAndParsed + (2 * ownSharedOneCost), budget) << "both operators must fit shared for this test to show the problem";
    auto bufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>(), budget);
    {
        auto [firstPipeline, firstHandlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::THROUGHPUT);
        CompiledExecutablePipelineStage first(firstPipeline, firstHandlers, options);
        MockedPipelineContext firstPec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
        first.start(firstPec);
        EXPECT_EQ(bufMgr->getReservedModelMemory(), copyCost) << "the first operator should copy";

        auto [secondPipeline, secondHandlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::THROUGHPUT);
        CompiledExecutablePipelineStage second(secondPipeline, secondHandlers, options);
        MockedPipelineContext secondPec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
        try
        {
            second.start(secondPec);
            ADD_FAILURE() << "the second operator should not fit";
        }
        catch (const Exception& exception)
        {
            EXPECT_EQ(exception.code(), ErrorCode::CannotAllocateBuffer) << exception.what();
        }
        EXPECT_EQ(bufMgr->getReservedModelMemory(), copyCost) << "the failed setup must not change the first reservation";
        first.stop(firstPec);
    }
    EXPECT_EQ(bufMgr->getReservedModelMemory(), 0U);
}

/// Operators of the same model share the reservation of payload and parsed model; it is released with the last of them.
TEST_F(InferModelPhysicalOperatorTest, OperatorsOfOneModelShareItsReservation)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr uint64_t numThreads = 8;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);
    const auto& backendModel = identityModel->getBackendModel();
    const auto payloadAndParsed = 2 * (backendModel.modelGraph.size + backendModel.modelWeights.size);

    auto bufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    auto [firstPipeline, firstHandlers] = createInferencePipeline(
        *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::COPY);
    auto [secondPipeline, secondHandlers] = createInferencePipeline(
        *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::COPY);
    auto first = std::make_unique<CompiledExecutablePipelineStage>(firstPipeline, firstHandlers, options);
    auto second = std::make_unique<CompiledExecutablePipelineStage>(secondPipeline, secondHandlers, options);
    MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};

    first->start(pec);
    const auto one = bufMgr->getReservedModelMemory();
    second->start(pec);
    const auto two = bufMgr->getReservedModelMemory();
    EXPECT_EQ(two - one, one - payloadAndParsed) << "the second operator reserves only its own part";

    first->stop(pec);
    first.reset();
    firstPipeline.reset();
    EXPECT_EQ(bufMgr->getReservedModelMemory(), one) << "payload and parsed model stay reserved for the second operator";

    second->stop(pec);
    second.reset();
    secondPipeline.reset();
    EXPECT_EQ(bufMgr->getReservedModelMemory(), 0U);
}

/// Two models, each used by two operators: every model reserves its payload and parsed model once, so the reservations
/// of a query add up per model, and all of them are released with the operators.
TEST_F(InferModelPhysicalOperatorTest, TwoModelsUsedTwiceAddUpPerModel)
{
    if (!identityModel.has_value() || !reductionModel.has_value())
    {
        GTEST_SKIP() << "Identity or reduction model unavailable in this environment";
    }
    constexpr uint64_t numThreads = 4;
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);
    const auto identityOutputs = makeOutputFieldNames(100);
    const auto identitySchemas = makeSchemas(identityOutputs);
    const auto reductionOutputs = makeOutputFieldNames(10);
    const auto reductionSchemas = makeSchemas(reductionOutputs);

    /// Reserved after starting two operators of every given model on one buffer manager; checks the release after stopping.
    const auto reservedForTwoEach = [&](const std::vector<const CompiledModel*>& models)
    {
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
        size_t reserved = 0;
        {
            std::vector<std::unique_ptr<CompiledExecutablePipelineStage>> stages;
            for (const auto* model : models)
            {
                const bool identity = model == &*identityModel;
                const auto& outputs = identity ? identityOutputs : reductionOutputs;
                const auto& [inputSchema, outputSchema] = identity ? identitySchemas : reductionSchemas;
                for (int use = 0; use < 2; ++use)
                {
                    auto [pipeline, handlers] = createInferencePipeline(
                        *model, inputSchema, outputSchema, {"input_blob"}, outputs, true, false, ModelInferenceMode::COPY);
                    stages.push_back(std::make_unique<CompiledExecutablePipelineStage>(pipeline, handlers, options));
                    stages.back()->start(pec);
                }
            }
            reserved = bufMgr->getReservedModelMemory();
            for (const auto& stage : stages)
            {
                stage->stop(pec);
            }
        }
        EXPECT_EQ(bufMgr->getReservedModelMemory(), 0U) << "reservations not released with the operators";
        return reserved;
    };

    const auto identityOnly = reservedForTwoEach({&*identityModel});
    const auto reductionOnly = reservedForTwoEach({&*reductionModel});
    EXPECT_EQ(reservedForTwoEach({&*identityModel, &*reductionModel}), identityOnly + reductionOnly);
}

/// The lower bound the worker checks before setup is what setup reserves for Shared(1) without streams. The identity model
/// has no intermediate results (a = 0), so for it the two must be equal, here for two operators of the model.
TEST_F(InferModelPhysicalOperatorTest, MinimumModelMemoryIsSharedOneWithoutStreams)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr uint64_t numThreads = 4;
    const auto outputFieldNames = makeOutputFieldNames(100);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);

    auto bufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
    size_t reserved = 0;
    {
        std::vector<std::unique_ptr<CompiledExecutablePipelineStage>> stages;
        for (int use = 0; use < 2; ++use)
        {
            auto [pipeline, handlers] = createInferencePipeline(
                *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::SHARED, 1);
            stages.push_back(std::make_unique<CompiledExecutablePipelineStage>(pipeline, handlers, options));
            stages.back()->start(pec);
        }
        reserved = bufMgr->getReservedModelMemory();
        for (const auto& stage : stages)
        {
            stage->stop(pec);
        }
    }
    const std::vector payloads{identityModel->getBackendModel(), identityModel->getBackendModel()};
    EXPECT_EQ(InferModelPhysicalOperator::minimumModelMemory(payloads, *bufMgr), reserved);
}

/// A model that running operators already hold costs a further query only its operators: payload and parsed model are not
/// counted again, as setup does not reserve them again.
TEST_F(InferModelPhysicalOperatorTest, MinimumModelMemorySkipsModelsAlreadyReserved)
{
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    const auto outputFieldNames = makeOutputFieldNames(100);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);
    const auto& payload = identityModel->getBackendModel();
    const auto modelSize = payload.modelGraph.size + payload.modelWeights.size;
    const std::vector payloads{payload};

    auto bufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, 4};
    const auto beforeFirst = InferModelPhysicalOperator::minimumModelMemory(payloads, *bufMgr);
    {
        auto [pipeline, handlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::SHARED, 1);
        CompiledExecutablePipelineStage first(pipeline, handlers, options);
        first.start(pec);
        EXPECT_EQ(beforeFirst - InferModelPhysicalOperator::minimumModelMemory(payloads, *bufMgr), 2 * modelSize);
        first.stop(pec);
    }
    EXPECT_EQ(InferModelPhysicalOperator::minimumModelMemory(payloads, *bufMgr), beforeFirst);
}

/// A payload the worker reserved when it received the plan is not reserved again at setup, and stays reserved as long
/// as the payload exists.
TEST_F(InferModelPhysicalOperatorTest, PayloadReservedAtReceiptIsNotReservedAgain)
{
    auto imported = NES::importModel(std::string(INFERENCE_TEST_DATA) + "/tiny_identity.onnx");
    if (!imported.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }
    constexpr size_t numFloats = 100;
    constexpr uint64_t numThreads = 8;
    const auto outputFieldNames = makeOutputFieldNames(numFloats);
    const auto [inputSchema, outputSchema] = makeSchemas(outputFieldNames);
    folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
    nautilus::engine::Options options;
    options.setOption("engine.Compilation", false);
    const auto modelSize = imported->getBackendModel().modelGraph.size + imported->getBackendModel().modelWeights.size;

    const auto reservedAfterSetup = [&](const CompiledModel& model, const std::shared_ptr<BufferManager>& bufMgr)
    {
        auto [pipeline, handlers] = createInferencePipeline(
            model, inputSchema, outputSchema, {"input_blob"}, outputFieldNames, true, false, ModelInferenceMode::COPY);
        CompiledExecutablePipelineStage stage(pipeline, handlers, options);
        MockedPipelineContext pec{emittedBuffers, bufMgr, INITIAL<WorkerThreadId>, numThreads};
        stage.start(pec);
        const auto reserved = bufMgr->getReservedModelMemory();
        stage.stop(pec);
        return reserved;
    };

    const auto localBufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    const auto local = NES::compileModel(*imported);
    ASSERT_TRUE(local.has_value());
    const auto reservedLocal = reservedAfterSetup(*local, localBufMgr);

    /// The same model as the worker gets it from a plan: its payload carries the reservation made at receipt.
    const auto bufMgr = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
    auto receipt = bufMgr->reserveModelMemory(modelSize);
    ASSERT_TRUE(receipt.has_value());
    std::shared_ptr<const void> payloadReservation = std::make_shared<const ModelMemoryReservation>(std::move(*receipt));
    const auto reflected = ReflectionContext{std::make_shared<ModelPayloads>()}.reflect(*imported);
    auto payload = imported->getBackendModel();
    payload.modelGraph.reservation = payloadReservation;
    payload.modelWeights.reservation = payloadReservation;
    payloadReservation.reset();
    auto received = std::make_shared<ModelPayloads>();
    received->add(payload);
    payload = {};
    std::optional<CompiledModel> receivedModel;
    {
        auto compiled = NES::compileModel(ReflectionContext{received}.unreflect<ImportedModel>(reflected));
        ASSERT_TRUE(compiled.has_value());
        receivedModel = std::move(*compiled);
    }

    EXPECT_EQ(reservedAfterSetup(*receivedModel, bufMgr), reservedLocal) << "the payload is counted once";
    EXPECT_EQ(bufMgr->getReservedModelMemory(), modelSize) << "the payload stays reserved while it exists";
    receivedModel.reset();
    received.reset();
    EXPECT_EQ(bufMgr->getReservedModelMemory(), 0U);
}

/// Identity model with 1 record, output collected as a single VARSIZED blob. Interpreted + compiled.
TEST_F(InferModelPhysicalOperatorTest, VarsizedOutputCorrectness)
{
    constexpr size_t numFloats = 100;

    /// Input schema: VARSIZED blob of packed floats
    auto inputSchema = std::vector{makeField("input_blob", DataType::Type::VARSIZED)} | std::ranges::to<TestSchema>();

    /// Output schema: input blob + single VARSIZED output blob
    auto outputSchema = std::vector{makeField("input_blob", DataType::Type::VARSIZED), makeField("output_blob", DataType::Type::VARSIZED)}
        | std::ranges::to<TestSchema>();

    auto inputBuffer = createInputBuffer(inputSchema, {makeFloats(numFloats)});
    if (!identityModel.has_value())
    {
        GTEST_SKIP() << "Identity model unavailable in this environment";
    }

    for (bool compiled : {false, true})
    {
        auto [pipeline, handlers] = createInferencePipeline(
            *identityModel, inputSchema, outputSchema, {"input_blob"}, {"output_blob"}, /*varsizedInput=*/true, /*varsizedOutput=*/true);
        CompiledExecutablePipelineStage stage(
            pipeline,
            handlers,
            [&]
            {
                nautilus::engine::Options opt;
                opt.setOption("engine.Compilation", compiled);
                opt.setOption("engine.backend", std::string("mlir"));
                return opt;
            }());

        folly::Synchronized<std::vector<TupleBuffer>> emittedBuffers;
        emittedBuffers.wlock()->reserve(16);
        auto bufMgr = BufferManager::create(
            TOTAL_MEMORY_IN_BYTES, UNPOOLED_MEMORY_FRACTION, BUFFER_ALIGNMENT, bufferSize, std::make_shared<NesDefaultMemoryAllocator>());
        MockedPipelineContext pec{emittedBuffers, bufMgr};

        stage.start(pec);
        stage.execute(inputBuffer, pec);
        stage.stop(pec);

        size_t totalRecords = 0;
        auto lockedBuffers = *emittedBuffers.rlock();
        for (auto& outBuf : lockedBuffers)
        {
            Testing::TestTupleBuffer ttb(outputSchema);
            auto view = ttb.open(outBuf);
            for (size_t row = 0; row < view.getNumberOfTuples(); ++row)
            {
                auto outputBlob = view[row]["output_blob"].as<std::string>();
                ASSERT_EQ(outputBlob.size(), numFloats * sizeof(float)) << "Output blob size mismatch (compiled=" << compiled << ")";

                /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast) byte-to-float unpacking
                const auto* floatPtr = reinterpret_cast<const float*>(outputBlob.data());
                for (size_t i = 0; i < numFloats; ++i)
                {
                    /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
                    EXPECT_NEAR(floatPtr[i], static_cast<float>(i + 1), 1e-5F)
                        << "Float " << i << " mismatch in output blob (compiled=" << compiled << ")";
                }
                ++totalRecords;
            }
        }
        EXPECT_EQ(totalRecords, 1U) << "(compiled=" << compiled << ")";
    }
}

/// NOLINTEND(readability-magic-numbers, readability-identifier-length, bugprone-unchecked-optional-access, fuchsia-default-arguments-declarations)

}
