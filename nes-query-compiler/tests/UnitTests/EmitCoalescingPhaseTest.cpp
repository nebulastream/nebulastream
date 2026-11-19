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
#include <cstdint>
#include <memory>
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
#include <CollectingScanPhysicalOperator.hpp>
#include <InputCollector.hpp>
#include <PhysicalOperator.hpp>
#include <PhysicalPlan.hpp>
#include <PhysicalPlanBuilder.hpp>
#include <Pipeline.hpp>
#include <PipelinedQueryPlan.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <ScanPhysicalOperator.hpp>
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

    struct Scan
    {
        bool raw;
        bool collects;
    };

    /// The scans that root the operator pipelines.
    /// A scan collects if it is a collecting scan with an `InputCollector` in its pipeline.
    static std::vector<Scan> scans(const PipelinedQueryPlan& plan)
    {
        std::vector<Scan> scans;
        for (const auto& pipeline : allPipelines(plan))
        {
            if (!pipeline->isOperatorPipeline())
            {
                continue;
            }
            const auto root = pipeline->getRootOperator();
            const bool hasCollector = std::ranges::any_of(
                pipeline->getOperatorHandlers(),
                [](const auto& entry) { return std::dynamic_pointer_cast<InputCollector>(entry.second) != nullptr; });
            if (root.tryGet<CollectingScanPhysicalOperator>())
            {
                scans.push_back({.raw = false, .collects = hasCollector});
            }
            else if (const auto scan = root.tryGet<ScanPhysicalOperator>())
            {
                scans.push_back({.raw = scan->isRaw(), .collects = false});
            }
        }
        return scans;
    }

    /// A source feeding `shared`, whose output goes to the sink and to `consumer`, so that `consumer` gets its own pipeline.
    std::shared_ptr<PipelinedQueryPlan> fanOut(const MemoryLayoutType sharedOutputLayout) const
    {
        auto source = makeSourceWrapper();
        auto shared = makeIntermediateWrapper(sharedOutputLayout);
        auto consumer = makeIntermediateWrapper(MemoryLayoutType::ROW_LAYOUT);
        auto sink = makeSinkWrapper("NATIVE");
        shared->addChild(source);
        consumer->addChild(shared);
        sink->addChild(shared);
        sink->addChild(consumer);
        return pipeline(sink);
    }
};

/// Only the scan that reads another pipeline's output collects; the raw scan behind the source does not.
TEST_F(EmitCoalescingPhaseTest, OnlyTheNonRawScanCollects)
{
    const auto plan = fanOut(MemoryLayoutType::ROW_LAYOUT);

    QueryCompilation::EmitCoalescingPhase::apply(*plan, DELAY);

    const auto found = scans(*plan);
    ASSERT_EQ(found.size(), 2U);
    for (const auto& scan : found)
    {
        EXPECT_EQ(scan.collects, !scan.raw);
    }
}

TEST_F(EmitCoalescingPhaseTest, ColumnarScanCollects)
{
    const auto plan = fanOut(MemoryLayoutType::COLUMNAR_LAYOUT);

    QueryCompilation::EmitCoalescingPhase::apply(*plan, DELAY);

    const auto found = scans(*plan);
    ASSERT_EQ(found.size(), 2U);
    EXPECT_EQ(std::ranges::count_if(found, [](const Scan& scan) { return scan.collects; }), 1);
}

TEST_F(EmitCoalescingPhaseTest, ZeroDelayLeavesThePlanAsItIs)
{
    const auto plan = fanOut(MemoryLayoutType::ROW_LAYOUT);

    QueryCompilation::EmitCoalescingPhase::apply(*plan, std::chrono::microseconds::zero());

    const auto found = scans(*plan);
    ASSERT_EQ(found.size(), 2U);
    EXPECT_TRUE(std::ranges::none_of(found, [](const Scan& scan) { return scan.collects; }));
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
