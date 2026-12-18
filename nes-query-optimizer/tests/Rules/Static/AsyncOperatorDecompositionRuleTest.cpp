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

#include <Rules/Static/AsyncDecompositionTest.hpp>

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/TimeUnit.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Rules/Static/AsyncOperatorDecompositionRule.hpp>
#include <Rules/Static/DecideFieldMappings.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Util/NonZeroSize.hpp>
#include <AsyncDelayLogicalOperator.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerAsyncConfiguration.hpp>

namespace NES
{
namespace
{
class AsyncOperatorDecompositionRuleTest : public AsyncDecompositionTest
{
protected:
    static LogicalOperator delay(const LogicalOperator& child, const std::string& name) { return delay(child, name, Host{"localhost"}); }

    static LogicalOperator delay(const LogicalOperator& child, const std::string& name, Host host)
    {
        const auto op = AsyncDelayLogicalOperator::create(
            child,
            FieldAccessLogicalFunction{field(child, name)},
            ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}, "0"});
        return placed(op, std::move(host));
    }
};

TEST_F(AsyncOperatorDecompositionRuleTest, LowersOrdinaryLogicalOperatorWithPairedHandoffAndRequiredOutput)
{
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");
    const auto plan = outputPlan(invocation, {"seed", "value"});
    const auto lowered = decompose(plan, {NonZeroSize{3}, NonZeroSize{5}});

    for (const auto& root : lowered.getRootOperators())
    {
        EXPECT_TRUE(
            std::ranges::none_of(
                BFSRange(root), [](const LogicalOperator& op) { return op.tryGetAs<AsynchronousOperator>().has_value(); }));
    }
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& descriptor = sources.front()->getSourceDescriptor();
    const auto& config = descriptor.getPluginData().getAs<AsyncSourceConfig>();
    EXPECT_EQ(descriptor.getHost(), Host{"localhost"});
    EXPECT_EQ(config.maxConcurrency, NonZeroSize{3});
    EXPECT_EQ(config.channel->getCapacity(), NonZeroSize{5});
    ASSERT_EQ(config.calls.getCalls().size(), 1);
    ASSERT_EQ(config.calls.getOutputs().size(), 2);
    EXPECT_EQ(config.calls.getCalls().front()->getDependencies().size(), 0);

    EXPECT_EQ(config.calls.getInputSchema().size(), 1);
    expectHandoff(lowered, source, sources.front());
    EXPECT_EQ(descriptor.getSchema().size(), 2);
    EXPECT_EQ(plan.getRootOperators().size(), 1);
}

TEST_F(AsyncOperatorDecompositionRuleTest, LeavesSynchronousProjectionUnchanged)
{
    const auto source = input({"seed"});
    const auto projection = projectField(source, "seed", "alias");
    const auto plan = outputPlan(projection, {"alias"});

    const auto lowered = decompose(plan);
    EXPECT_EQ(lowered.getRootOperators(), plan.getRootOperators());
    EXPECT_TRUE(asyncSources(lowered).empty());
}

TEST_F(AsyncOperatorDecompositionRuleTest, FusesSameWorkerAliasChainsButKeepsEveryInvocationDistinct)
{
    const auto source = input({"seed"});
    const auto first = delay(source, "seed");
    const auto firstAlias = projectField(first, "value", "one");
    const auto second = delay(firstAlias, "one");
    const auto secondAlias = projectField(second, "value", "two");
    const auto third = delay(secondAlias, "two");
    const auto plan = outputPlan(third, {"two", "value"});
    const auto lowered = decompose(plan);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& graph = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>().calls;
    ASSERT_EQ(graph.getCalls().size(), 3);
    ASSERT_EQ(graph.getRequiredCalls().size(), 3);
    EXPECT_NE(graph.getCalls()[0], graph.getCalls()[1]);
    EXPECT_NE(graph.getCalls()[1], graph.getCalls()[2]);
    EXPECT_EQ(graph.getCalls()[1]->getDependencies().size(), 1);
    EXPECT_EQ(graph.getCalls()[2]->getDependencies().size(), 1);
}

TEST_F(AsyncOperatorDecompositionRuleTest, NarrowingProjectionBelowAsyncOperatorStaysUpstreamOfHandoff)
{
    const auto source = input({"used", "pruned_payload"});
    const auto pruned = projectField(source, "used", "used");
    const auto invocation = delay(pruned, "used");
    const auto plan = outputPlan(invocation, {"used", "value"});
    const auto lowered = decompose(plan);

    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& descriptor = sources.front()->getSourceDescriptor();
    EXPECT_EQ(descriptor.getSchema().size(), 2);
    EXPECT_TRUE(descriptor.getSchema().getFieldByName(Identifier::parse("used")).has_value());
    EXPECT_TRUE(descriptor.getSchema().getFieldByName(Identifier::parse("value")).has_value());
    EXPECT_FALSE(descriptor.getSchema().getFieldByName(Identifier::parse("pruned_payload")).has_value());

    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto handoff = lowered.getRootOperators().front().getAs<SinkLogicalOperator>();
    const auto sinkDescriptor = handoff->getSinkDescriptor();
    ASSERT_TRUE(sinkDescriptor.has_value());
    const auto sinkSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor->getSchema());
    ASSERT_NE(sinkSchema, nullptr);
    EXPECT_EQ(sinkSchema->size(), 1);
    EXPECT_TRUE(sinkSchema->getFieldByName(Identifier::parse("used")).has_value());
    EXPECT_FALSE(sinkSchema->getFieldByName(Identifier::parse("value")).has_value());
    EXPECT_FALSE(sinkSchema->getFieldByName(Identifier::parse("pruned_payload")).has_value());
}

TEST_F(AsyncOperatorDecompositionRuleTest, PreservesAllUpstreamOriginIdsOnAsyncSource)
{
    const auto withOrigins = [](const LogicalOperator& op, std::vector<OriginId> origins)
    {
        auto traits = op.getTraitSet();
        traits.insert(OutputOriginIdsTrait{std::move(origins)});
        return op.withTraitSet(std::move(traits));
    };
    const auto left = withOrigins(placed(utils.createSource("left_input", std::vector<std::string>{"seed"})), {OriginId{1}});
    const auto right = withOrigins(placed(utils.createSource("right_input", std::vector<std::string>{"seed"})), {OriginId{2}});
    const auto combined = withOrigins(placed(UnionLogicalOperator::create({left, right})), {OriginId{1}, OriginId{2}});
    const auto invocation = withOrigins(delay(combined, "seed"), {OriginId{1}, OriginId{2}});
    const auto plan = outputPlan(invocation, {"seed", "value"});
    const auto lowered = decompose(plan);

    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto originsTrait = sources.front()->getTraitSet().tryGet<OutputOriginIdsTrait>();
    ASSERT_TRUE(originsTrait.has_value());
    const std::vector<OriginId> actualOrigins{(*originsTrait)->begin(), (*originsTrait)->end()};
    EXPECT_EQ(actualOrigins, (std::vector<OriginId>{OriginId{1}, OriginId{2}}));
}

TEST_F(AsyncOperatorDecompositionRuleTest, ComputedProjectionRemainsAnAsyncFusionBoundary)
{
    const auto source = input({"seed"});
    const auto first = delay(source, "seed");
    const auto computed = placed(
        ProjectionLogicalOperator::create(
            first,
            {{Identifier::parse("computed"), ConstantValueLogicalFunction{field(first, "value").getDataType(), "1"}}},
            ProjectionLogicalOperator::Asterisk{false}));
    const auto second = delay(computed, "computed");
    const auto plan = outputPlan(second, {"computed", "value"});
    const auto lowered = decompose(plan);
    EXPECT_EQ(asyncSources(lowered).size(), 2);
}

TEST_F(AsyncOperatorDecompositionRuleTest, DifferentWorkerPlacementStopsFusionAcrossAnAlias)
{
    const auto source = input({"seed"});
    const auto first = delay(source, "seed");
    const auto alias = projectField(first, "value", "intermediate");
    const auto second = delay(alias, "intermediate", Host{"worker-two"});
    const auto plan = outputPlan(second, {"intermediate", "value"});
    const auto lowered = decompose(plan);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 2);
    for (const auto& asyncSource : sources)
    {
        const auto& graph = asyncSource->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>().calls;
        ASSERT_EQ(graph.getCalls().size(), 1);
        EXPECT_TRUE(graph.getCalls().front()->getDependencies().empty());
    }
}

TEST_F(AsyncOperatorDecompositionRuleTest, SharesSingleAsyncStageWithinOneWorkerFragment)
{
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");
    const auto left = projectField(invocation, "value", "value");
    const auto right = projectField(invocation, "value", "value");
    const auto combined = placed(UnionLogicalOperator::create({left, right}));
    const auto plan = outputPlan(combined, {"value"});

    const auto lowered = decompose(plan);
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);

    const auto rewrittenUnion = lowered.getRootOperators().at(1).getChildren().front();
    ASSERT_EQ(rewrittenUnion.getChildren().size(), 2);
    const auto leftChild = rewrittenUnion.getChildren().at(0).getChildren().front();
    const auto rightChild = rewrittenUnion.getChildren().at(1).getChildren().front();
    EXPECT_EQ(leftChild, rightChild);
    EXPECT_EQ(leftChild, LogicalOperator{sources.front()});
}

TEST_F(AsyncOperatorDecompositionRuleTest, RejectsDuplicateRootsAboveAnAsyncCall)
{
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");
    const auto sink = utils.createSink(invocation, "output", std::vector<std::string>{"seed", "value"});
    const auto plan = utils.createPlan({sink, sink});

    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decompose(plan)), ErrorCode::UnsupportedQuery);
}

TEST_F(AsyncOperatorDecompositionRuleTest, RepeatedAsyncInputCanOnlyBeSharedLocally)
{
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");
    const auto repeated = UnionLogicalOperator::create({invocation, invocation});
    const std::vector<std::string> fields{"seed", "value"};
    const auto localSink = utils.createSink(placed(repeated), "local", fields);
    const auto remoteSink = utils.createSink(placed(repeated, Host{"worker-two"}), "remote", fields);
    const auto remotePlan = utils.createPlan(remoteSink);

    const auto lowered = decompose(utils.createPlan(localSink));
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto output = lowered.getRootOperators().back().getAs<SinkLogicalOperator>();
    const auto inputs = output->getChild().getChildren();
    ASSERT_EQ(inputs.size(), 2);
    EXPECT_EQ(inputs.front(), LogicalOperator{sources.front()});
    EXPECT_EQ(inputs.back(), inputs.front());
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decompose(remotePlan)), ErrorCode::UnsupportedQuery);
}

TEST_F(AsyncOperatorDecompositionRuleTest, RejectsAsyncBelowASharedAncestorBeforeCreatingStages)
{
    /// Invalid sharing must be rejected before the optimizer uses the catalog.
    const AsyncOperatorDecompositionRule rule{QueryOptimizerAsyncConfiguration{std::nullopt, std::nullopt}, nullptr};
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");

    /// Two sinks consume the same call.
    const auto sinkA = utils.createSink(invocation, "out_a", std::vector<std::string>{"seed", "value"});
    const auto sinkB = utils.createSink(invocation, "out_b", std::vector<std::string>{"seed", "value"});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(rule.apply(utils.createPlan({sinkA, sinkB}))), ErrorCode::UnsupportedQuery);

    /// A union consumes the same call on two workers.
    const auto localBranch = projectField(invocation, "value", "value");
    const auto remoteBranch = projectField(invocation, "value", "value", Host{"worker-two"});
    const auto crossWorkerUnion = placed(UnionLogicalOperator::create({localBranch, remoteBranch}), Host{"worker-two"});
    const auto crossWorkerSink = utils.createSink(crossWorkerUnion, "out_cross", std::vector<std::string>{"value"});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(rule.apply(utils.createPlan(crossWorkerSink))), ErrorCode::UnsupportedQuery);

    /// Only one branch contains a second async call.
    const auto aliased = projectField(invocation, "value", "intermediate");
    const auto downstreamAsync = delay(aliased, "intermediate");
    const auto asyncValueBranch = projectField(downstreamAsync, "value", "value");
    const auto mixedUnion = placed(UnionLogicalOperator::create({asyncValueBranch, localBranch}));
    const auto mixedSink = utils.createSink(mixedUnion, "out_mixed", std::vector<std::string>{"value"});
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(rule.apply(utils.createPlan(mixedSink))), ErrorCode::UnsupportedQuery);
}

TEST_F(AsyncOperatorDecompositionRuleTest, RejectsAsyncCallBelowAProjectionSharedByTwoSinks)
{
    const auto source = input({"seed"});
    const auto invocation = delay(source, "seed");
    const auto projection = projectField(invocation, "value", "value");
    const auto left = utils.createSink(projection, "left", std::vector<std::string>{"value"});
    const auto right = utils.createSink(projection, "right", std::vector<std::string>{"value"});
    const auto plan = utils.createPlan({left, right});

    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decompose(plan)), ErrorCode::UnsupportedQuery);
}

TEST_F(AsyncOperatorDecompositionRuleTest, PreservesSharedSynchronousUpstreamSubplanAcrossMultipleSinks)
{
    const auto source = input({"seed", "extra"});
    const auto sharedProjection = projectField(source, "seed", "seed");
    const auto asyncBranch = delay(sharedProjection, "seed");
    const auto asyncSink = utils.createSink(asyncBranch, "async_output", std::vector<std::string>{"seed", "value"});
    const auto syncSink = utils.createSink(sharedProjection, "sync_output", std::vector<std::string>{"seed"});
    const auto plan = utils.createPlan({asyncSink, syncSink});

    const auto lowered = decompose(plan);
    ASSERT_EQ(lowered.getRootOperators().size(), 3);
    ASSERT_EQ(asyncSources(lowered).size(), 1);

    const auto rewrittenSharedFromHandoff = lowered.getRootOperators().at(0).getChildren().front();
    const auto rewrittenSharedFromSyncSink = lowered.getRootOperators().at(2).getChildren().front();
    EXPECT_EQ(rewrittenSharedFromHandoff, rewrittenSharedFromSyncSink);
}

TEST_F(AsyncOperatorDecompositionRuleTest, AsyncOptimizerConfigRejectsNonPositiveBoundsAndParsesNonZeroSize)
{
    const auto schema = QueryOptimizerAsyncConfiguration::getConfigSchema();
    for (const auto* const fieldName : {"async.max_concurrency", "async.channel_capacity"})
    {
        for (const int64_t badValue : {int64_t{0}, int64_t{-1}})
        {
            const Schema<LiteralConfigValue, Ordered> raw{{QualifiedIdentifier::parse(fieldName), badValue}};
            EXPECT_FALSE(toExpected(resolveConfig(raw, schema)).has_value());
        }
    }
    const Schema<LiteralConfigValue, Ordered> valid{
        {QualifiedIdentifier::parse("async.max_concurrency"), int64_t{1}},
        {QualifiedIdentifier::parse("async.channel_capacity"), int64_t{2}}};
    const auto resolved = toExpected(resolveConfig(valid, schema));
    ASSERT_TRUE(resolved.has_value());
    const auto config = QueryOptimizerAsyncConfiguration::fromConfig(InstantiatedConfig{*resolved});
    EXPECT_EQ(config.maxConcurrency, NonZeroSize{1});
    EXPECT_EQ(config.channelCapacity, NonZeroSize{2});
}

TEST_F(AsyncOperatorDecompositionRuleTest, RefreshesDownstreamFieldMappingsAfterAbsorbingConflictRenamedProjection)
{
    const auto source = input({"a", "b"});
    const auto invocation = delay(source, "a");
    const auto swapped = placed(
        ProjectionLogicalOperator::create(
            invocation,
            {
                {Identifier::parse("a"), FieldAccessLogicalFunction{field(invocation, "b")}},
                {Identifier::parse("b"), FieldAccessLogicalFunction{field(invocation, "a")}},
                {Identifier::parse("delayed"), FieldAccessLogicalFunction{field(invocation, "value")}},
            },
            ProjectionLogicalOperator::Asterisk{false}));
    const auto filtered = placed(
        SelectionLogicalOperator::create(
            swapped,
            EqualsLogicalFunction{FieldAccessLogicalFunction{field(swapped, "a")}, FieldAccessLogicalFunction{field(swapped, "b")}}));
    const auto watermarked = placed(
        EventTimeWatermarkAssignerLogicalOperator::create(
            filtered, FieldAccessLogicalFunction{field(filtered, "a")}, Windowing::TimeUnit{1}));
    const auto sink = utils.createSink(watermarked, "output", std::vector<std::string>{"a", "b", "delayed"});
    const auto mappedPlan = DecideFieldMappings{}.apply(utils.createPlan(sink));

    const auto preWatermark = mappedPlan.getRootOperators().front().getChildren().front();
    const auto preSelection = preWatermark.getChildren().front();
    ASSERT_EQ(
        preSelection.getTraitSet().get<FieldMappingTrait>()->getMapping(field(preSelection, "a").unbound()),
        QualifiedIdentifier::create(Identifier::parse("A"), Identifier::parse("new")));
    ASSERT_EQ(
        preWatermark.getTraitSet().get<FieldMappingTrait>()->getMapping(field(preWatermark, "a").unbound()),
        QualifiedIdentifier::create(Identifier::parse("A"), Identifier::parse("new")));

    const auto lowered = decompose(mappedPlan);
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto postWatermark = lowered.getRootOperators().back().getChildren().front();
    const auto postSelection = postWatermark.getChildren().front();
    for (const auto& ancestor : {postSelection, postWatermark})
    {
        const auto mapping = ancestor.getTraitSet().get<FieldMappingTrait>();
        EXPECT_EQ(mapping->getMapping(field(ancestor, "a").unbound()), QualifiedIdentifier::parse("A"));
        EXPECT_EQ(mapping->getMapping(field(ancestor, "b").unbound()), QualifiedIdentifier::parse("B"));
        EXPECT_EQ(mapping->getMapping(field(ancestor, "delayed").unbound()), QualifiedIdentifier::parse("DELAYED"));
    }
}
}
}
