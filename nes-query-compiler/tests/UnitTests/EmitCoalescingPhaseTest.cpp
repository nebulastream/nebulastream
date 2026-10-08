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
#include <cstdint>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <tuple>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Phases/EmitCoalescingPhase.hpp>
#include <Phases/PipeliningPhase.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <CoalescingEmitOperatorHandler.hpp>
#include <EmitPhysicalOperator.hpp>
#include <PhysicalOperator.hpp>
#include <PhysicalPlan.hpp>
#include <PhysicalPlanBuilder.hpp>
#include <Pipeline.hpp>
#include <PipelinedQueryPlan.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <SinkPhysicalOperator.hpp>
#include <SourceDescriptorPhysicalOperator.hpp>
#include <UnionPhysicalOperator.hpp>

namespace NES
{
namespace
{
using PipelineLocation = PhysicalOperatorWrapper::PipelineLocation;
constexpr std::chrono::microseconds DELAY{1000};
constexpr uint64_t OPERATOR_BUFFER_SIZE = 4096;

PhysicalOperator closingOperator(const Pipeline& pipeline)
{
    auto current = pipeline.getRootOperator();
    while (const auto child = current.getChild())
    {
        current = *child;
    }
    return current;
}

std::vector<std::shared_ptr<Pipeline>> allPipelines(const PipelinedQueryPlan& plan)
{
    std::vector<std::shared_ptr<Pipeline>> pipelines;
    std::unordered_set<const Pipeline*> visited;
    std::vector<std::shared_ptr<Pipeline>> pending = plan.getPipelines();
    while (!pending.empty())
    {
        auto pipeline = std::move(pending.back());
        pending.pop_back();
        if (visited.insert(pipeline.get()).second)
        {
            pending.insert(pending.end(), pipeline->getSuccessors().begin(), pipeline->getSuccessors().end());
            pipelines.push_back(std::move(pipeline));
        }
    }
    return pipelines;
}

auto resolveDelay(const int64_t delay)
{
    const Schema<LiteralConfigValue, Ordered> passed{
        LiteralConfigValue{QualifiedIdentifier::parse("emit_coalescing_delay_us"), ConfigLiteral{delay}}};
    return resolveConfig(passed, QueryExecutionConfiguration::getConfigSchema());
}
}

class EmitCoalescingPhaseTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("EmitCoalescingPhaseTest.log", LogLevel::LOG_DEBUG); }

    static Schema<UnqualifiedUnboundField, Ordered> createSchema()
    {
        return Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("id"), DataTypeProvider::provideDataType(DataType::Type::UINT64)},
            {Identifier::parse("value"), DataTypeProvider::provideDataType(DataType::Type::UINT64)}};
    }

    static std::shared_ptr<PhysicalOperatorWrapper> makeSourceWrapper()
    {
        auto schema = createSchema();
        const Schema<LiteralConfigValue, Ordered> values{
            LiteralConfigValue{QualifiedIdentifier::parse("FILE_SOURCE.FILE_PATH"), "/dev/null"},
            LiteralConfigValue{QualifiedIdentifier::parse("SOURCE.HOST"), "localhost"},
            LiteralConfigValue{QualifiedIdentifier::parse("INPUT_FORMATTER.TYPE"), "CSV"}};
        auto configSchema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV")).value();
        auto [generalConfig, pluginConfig, inputFormatterDescriptor, declaredSchema] = configSchema.resolveConfigs(values).value();
        auto descriptor = PhysicalSourceBuilder{std::move(generalConfig), std::move(pluginConfig), std::move(inputFormatterDescriptor)}
                              .build(PhysicalSourceId{1}, schema, Identifier::parse("src_1"))
                              .value();
        auto sourceOp = SourceDescriptorPhysicalOperator(std::move(descriptor), OriginId(1));
        return std::make_shared<PhysicalOperatorWrapper>(
            PhysicalOperator{sourceOp}, schema, schema, MemoryLayoutType::ROW_LAYOUT, MemoryLayoutType::ROW_LAYOUT, PipelineLocation::SCAN);
    }

    static std::shared_ptr<PhysicalOperatorWrapper> makeSinkWrapper(const std::string& outputFormat)
    {
        auto schema = createSchema();
        auto [generalConfig, sinkSchema, pluginSinkConfig, outputFormatterDescriptor]
            = SinkConfigSchema::create(Identifier::parse("Print"), Identifier::parse(outputFormat))
                  .value()
                  .resolveConfigs(
                      Schema<LiteralConfigValue, Ordered>{
                          LiteralConfigValue{QualifiedIdentifier::parse("SINK.HOST"), "localhost"},
                          LiteralConfigValue{QualifiedIdentifier::parse("OUTPUT_FORMATTER.TYPE"), outputFormat}})
                  .value();
        auto descriptor = SinkDescriptor::createAnonymous(
            INITIAL_SINK_ID,
            std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(schema),
            std::move(generalConfig),
            std::move(pluginSinkConfig),
            std::move(outputFormatterDescriptor));
        auto sinkOp = SinkPhysicalOperator(descriptor);
        return std::make_shared<PhysicalOperatorWrapper>(
            PhysicalOperator{sinkOp},
            schema,
            schema,
            MemoryLayoutType::ROW_LAYOUT,
            MemoryLayoutType::ROW_LAYOUT,
            PipelineLocation::INTERMEDIATE);
    }

    /// A fusible pass-through operator, @see PipeliningPhaseFanOutTest::makeIntermediateWrapper.
    static std::shared_ptr<PhysicalOperatorWrapper> makeIntermediateWrapper(const MemoryLayoutType outputLayout)
    {
        auto schema = createSchema();
        return std::make_shared<PhysicalOperatorWrapper>(
            PhysicalOperator{UnionPhysicalOperator()},
            schema,
            schema,
            MemoryLayoutType::ROW_LAYOUT,
            outputLayout,
            PipelineLocation::INTERMEDIATE);
    }

    static std::shared_ptr<PipelinedQueryPlan> pipeline(const std::shared_ptr<PhysicalOperatorWrapper>& sinkRoot)
    {
        auto builder = PhysicalPlanBuilder(QueryId{1});
        builder.addSinkRoot(sinkRoot);
        builder.setOperatorBufferSize(OPERATOR_BUFFER_SIZE);
        return QueryCompilation::PipeliningPhase::apply(std::move(builder).finalize());
    }

    /// Whether the handler of each closing emit of the operator pipelines coalesces.
    static std::vector<bool> coalescesPerEmit(const PipelinedQueryPlan& plan)
    {
        std::vector<bool> emits;
        for (const auto& pipeline : allPipelines(plan))
        {
            if (!pipeline->isOperatorPipeline())
            {
                continue;
            }
            if (const auto emit = closingOperator(*pipeline).tryGet<EmitPhysicalOperator>())
            {
                const auto& handler = pipeline->getOperatorHandlers().at(emit->getOperatorHandlerId());
                emits.push_back(std::dynamic_pointer_cast<CoalescingEmitOperatorHandler>(handler) != nullptr);
            }
        }
        return emits;
    }
};

/// The emit before a sink of `outputFormat`, whose output has `outputLayout`, under `delay`.
struct SingleEmit
{
    std::string name;
    MemoryLayoutType outputLayout;
    std::string outputFormat;
    std::chrono::microseconds delay;
    bool coalesces;

    friend void PrintTo(const SingleEmit& emit, std::ostream* os) { *os << emit.name; }
};

class EmitCoalescingPhaseSingleEmitTest : public EmitCoalescingPhaseTest, public testing::WithParamInterface<SingleEmit>
{
};

TEST_P(EmitCoalescingPhaseSingleEmitTest, CoalescesOnlyEmitsThatCanBeReadBack)
{
    const auto& emit = GetParam();
    auto source = makeSourceWrapper();
    auto op = makeIntermediateWrapper(emit.outputLayout);
    auto sink = makeSinkWrapper(emit.outputFormat);
    op->addChild(source);
    sink->addChild(op);
    const auto plan = pipeline(sink);

    QueryCompilation::EmitCoalescingPhase::apply(*plan, emit.delay);

    EXPECT_EQ(coalescesPerEmit(*plan), std::vector{emit.coalesces});
}

INSTANTIATE_TEST_SUITE_P(
    Emits,
    EmitCoalescingPhaseSingleEmitTest,
    testing::Values(
        SingleEmit{
            .name = "Row", .outputLayout = MemoryLayoutType::ROW_LAYOUT, .outputFormat = "NATIVE", .delay = DELAY, .coalesces = true},
        SingleEmit{
            .name = "Columnar",
            .outputLayout = MemoryLayoutType::COLUMNAR_LAYOUT,
            .outputFormat = "NATIVE",
            .delay = DELAY,
            .coalesces = true},
        SingleEmit{
            .name = "Formatting", .outputLayout = MemoryLayoutType::ROW_LAYOUT, .outputFormat = "CSV", .delay = DELAY, .coalesces = false},
        SingleEmit{
            .name = "ZeroDelay",
            .outputLayout = MemoryLayoutType::ROW_LAYOUT,
            .outputFormat = "NATIVE",
            .delay = std::chrono::microseconds::zero(),
            .coalesces = false}),
    [](const testing::TestParamInfo<SingleEmit>& info) { return info.param.name; });

/// A shared emit reached through several paths coalesces, and so does every consumer's emit.
TEST_F(EmitCoalescingPhaseTest, EveryEmitOfAFanOutCoalesces)
{
    auto source = makeSourceWrapper();
    auto shared = makeIntermediateWrapper(MemoryLayoutType::ROW_LAYOUT);
    auto consumer = makeIntermediateWrapper(MemoryLayoutType::ROW_LAYOUT);
    auto sink = makeSinkWrapper("NATIVE");
    shared->addChild(source);
    consumer->addChild(shared);
    sink->addChild(shared);
    sink->addChild(consumer);
    const auto plan = pipeline(sink);

    QueryCompilation::EmitCoalescingPhase::apply(*plan, DELAY);

    const auto emits = coalescesPerEmit(*plan);
    ASSERT_EQ(emits.size(), 2U);
    for (const bool coalesces : emits)
    {
        EXPECT_TRUE(coalesces);
    }
}

TEST_F(EmitCoalescingPhaseTest, DelayAboveOneMinuteIsRejected)
{
    constexpr int64_t oneMinute = 60'000'000;
    const auto [resolved, errors] = resolveDelay(oneMinute);
    EXPECT_TRUE(errors.empty()) << errors;
    EXPECT_EQ(QueryExecutionConfiguration::fromConfig(InstantiatedConfig{resolved}).emitCoalescingDelay, oneMinute);
    EXPECT_EQ(std::get<1>(resolveDelay(oneMinute + 1)).failedInstantiations.size(), 1U);
}

}
