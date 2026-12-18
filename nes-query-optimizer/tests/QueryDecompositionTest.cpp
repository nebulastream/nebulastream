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

#include <Placement/QueryDecomposition.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>
#include <NetworkTopology.hpp>
#include <OptimizerTestUtils.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{
/// NOLINTBEGIN(bugprone-unchecked-optional-access)
namespace
{

class TestDecompositionCatalog final : public Catalog
{
public:
    explicit TestDecompositionCatalog(PlacementTopology topology) : topology(std::move(topology)) { }

    [[nodiscard]] std::unordered_set<SourceDescriptor> resolveSource(const Identifier&) const override
    {
        INVARIANT(false, "Unexpected resolveSource call");
        std::unreachable();
    }

    SourceDescriptor createAnonymousSource(
        ConnectorKind,
        Schema<UnqualifiedUnboundField, Ordered> schema,
        GeneralSourceConfig generalConfig,
        PluginSourceConfiguration pluginConfig,
        InputFormatterDescriptor formatter) override
    {
        return unwrapOrThrow(
            PhysicalSourceBuilder{std::move(generalConfig), std::move(pluginConfig), std::move(formatter)}.build(
                PhysicalSourceId{nextSourceId++}, std::move(schema)));
    }

    [[nodiscard]] SinkDescriptor getSinkDescriptor(const Identifier&) const override
    {
        INVARIANT(false, "Unexpected getSinkDescriptor call");
        std::unreachable();
    }

    SinkDescriptor createAnonymousSink(
        ConnectorKind,
        AnonymousSinkSchema schema,
        GeneralSinkConfig generalConfig,
        PluginSinkConfiguration pluginConfig,
        OutputFormatterDescriptor formatter) override
    {
        return SinkDescriptor::createAnonymous(
            SinkId{nextSinkId++}, std::move(schema), std::move(generalConfig), std::move(pluginConfig), std::move(formatter));
    }

    [[nodiscard]] PlacementTopology getPlacementTopology() const override { return topology; }

    [[nodiscard]] RegisteredModel getModel(std::string_view) const override
    {
        INVARIANT(false, "Unexpected getModel call");
        std::unreachable();
    }

    [[nodiscard]] bool containsQuery(const Identifier&) const override { return false; }

    [[nodiscard]] int64_t createdAnonymousSources() const { return nextSourceId - INITIAL_CONNECTOR_ID; }

    [[nodiscard]] int64_t createdAnonymousSinks() const { return nextSinkId - INITIAL_CONNECTOR_ID; }

private:
    static constexpr int64_t INITIAL_CONNECTOR_ID = 100;
    PlacementTopology topology;
    int64_t nextSourceId = INITIAL_CONNECTOR_ID;
    int64_t nextSinkId = INITIAL_CONNECTOR_ID;
};

class QueryDecompositionTest : public Testing::BaseUnitTest
{
public:
    static constexpr size_t BASE_DATA_PORT = 9100;

    static void SetUpTestSuite() { Logger::setupLogging("QueryDecompositionTest.log", LogLevel::LOG_DEBUG); }

    static LogicalOperator
    placeOn(const LogicalOperator& op, const Host& host, const Schema<UnqualifiedUnboundField, Ordered>& orderedSchema)
    {
        TraitSet traits = op.getTraitSet();
        traits.insert(FieldOrderingTrait{orderedSchema});
        traits.insert(PlacementTrait{host});
        return op.withTraitSet(std::move(traits));
    }

    static LogicalOperator makeFilter(const LogicalOperator& child, const std::string& fieldName, const std::string& literal)
    {
        const auto field = child.getOutputSchema().getFieldByName(Identifier::parse(fieldName)).value();
        return SelectionLogicalOperator::create(
            child,
            EqualsLogicalFunction{
                FieldAccessLogicalFunction{field},
                ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}, literal}});
    }

    static PlacementTopology makeLinearTopology(const std::vector<Host>& hosts)
    {
        std::vector<std::pair<Host, Host>> edges;
        std::unordered_map<Host, WorkerInfo> workers;
        for (size_t idx = 0; idx < hosts.size(); ++idx)
        {
            workers.emplace(
                hosts.at(idx),
                WorkerInfo{.dataAddress = "127.0.0.1:" + std::to_string(BASE_DATA_PORT + idx), .freeCapacity = CapacityKind::Unlimited{}});
            if (idx + 1 < hosts.size())
            {
                edges.emplace_back(hosts.at(idx), hosts.at(idx + 1));
            }
        }
        return PlacementTopology{.graph = NetworkTopology::create(hosts, edges), .workers = std::move(workers)};
    }

    static QueryOptimizerNetworkConfiguration defaultNetworkConfig()
    {
        return QueryOptimizerNetworkConfiguration{std::nullopt, std::nullopt, std::nullopt, std::nullopt, std::nullopt};
    }

    OptimizerTestUtils utils;
};

/// Regression (1.1.i): a diamond placed entirely on W1 upstream of a W1 -> W2 network cut must retain
/// pointer-identity sharing inside W1's NetworkSink fragment (no tree-unrolling via .withInferredSchema()).
TEST_F(QueryDecompositionTest, PreservesUpstreamDiamondBeforeNetworkCut)
{
    const Host worker1{"worker-1"};
    const Host worker2{"worker-2"};
    const auto topology = makeLinearTopology({worker1, worker2});
    auto catalog = std::make_shared<TestDecompositionCatalog>(topology);
    const auto schema = utils.createSchema({"a", "b"});

    const auto source = placeOn(utils.createSource("src", schema), worker1, schema);
    const auto shared = placeOn(makeFilter(source, "a", "1"), worker1, schema);
    const auto branchA = placeOn(makeFilter(shared, "b", "2"), worker1, schema);
    const auto branchB = placeOn(makeFilter(shared, "b", "3"), worker1, schema);
    const auto merged = placeOn(UnionLogicalOperator::create({branchA, branchB}), worker1, schema);
    const auto sink = placeOn(utils.createSink(merged, "out", schema), worker2, schema);

    const QueryDecomposer decomposer{catalog, topology, defaultNetworkConfig()};
    const auto plansByNode = decomposer.decompose(utils.createPlan(sink));

    ASSERT_EQ(plansByNode.at(worker1).size(), 1U);
    ASSERT_EQ(plansByNode.at(worker1).front().getRootOperators().size(), 1U);
    const auto w1Sink = plansByNode.at(worker1).front().getRootOperators().front();
    const auto w1Union = w1Sink.getChildren().at(0);
    ASSERT_EQ(w1Union.getChildren().size(), 2U);

    const auto w1BranchA = w1Union.getChildren().at(0);
    const auto w1BranchB = w1Union.getChildren().at(1);
    EXPECT_NE(w1BranchA, w1BranchB);
    /// Both branches inside W1's fragment must reference the exact same shared operator and source instance.
    EXPECT_EQ(w1BranchA.getChildren().at(0), w1BranchB.getChildren().at(0));
    EXPECT_EQ(w1BranchA.getChildren().at(0).getChildren().at(0), source);
}

/// Regression (1.2.i): when two consumers on W2 read from the same upstream operator on W1 (including across
/// an intermediate routing hop W_mid), decomposition must reuse a single network channel per hop and share
/// one NetworkSource instance across both consumers on W2.
TEST_F(QueryDecompositionTest, MemoizesNetworkHopAcrossCrossNodeDiamond)
{
    const Host worker1{"worker-1"};
    const Host workerMid{"worker-mid"};
    const Host worker2{"worker-2"};
    const auto topology = makeLinearTopology({worker1, workerMid, worker2});
    auto catalog = std::make_shared<TestDecompositionCatalog>(topology);
    const auto schema = utils.createSchema({"a", "b"});

    const auto source = placeOn(utils.createSource("src", schema), worker1, schema);
    const auto shared = placeOn(makeFilter(source, "a", "1"), worker1, schema);
    const auto branchA = placeOn(makeFilter(shared, "b", "2"), worker2, schema);
    const auto branchB = placeOn(makeFilter(shared, "b", "3"), worker2, schema);
    const auto merged = placeOn(UnionLogicalOperator::create({branchA, branchB}), worker2, schema);
    const auto sink = placeOn(utils.createSink(merged, "out", schema), worker2, schema);

    const QueryDecomposer decomposer{catalog, topology, defaultNetworkConfig()};
    const auto plansByNode = decomposer.decompose(utils.createPlan(sink));

    /// Only 2 hops (worker1 -> workerMid, workerMid -> worker2) should be created, not 4.
    EXPECT_EQ(catalog->createdAnonymousSources(), 2);
    EXPECT_EQ(catalog->createdAnonymousSinks(), 2);
    ASSERT_EQ(plansByNode.at(worker1).size(), 1U);
    ASSERT_EQ(plansByNode.at(workerMid).size(), 1U);
    ASSERT_EQ(plansByNode.at(worker2).size(), 1U);

    const auto w2Union = plansByNode.at(worker2).front().getRootOperators().front().getChildren().at(0);
    const auto w2BranchA = w2Union.getChildren().at(0);
    const auto w2BranchB = w2Union.getChildren().at(1);
    EXPECT_EQ(w2BranchA.getChildren().at(0), w2BranchB.getChildren().at(0))
        << "both consumers on W2 must share the exact same NetworkSource operator instance";
}

/// Regression (1.3.i): multi-root plans (and local+remote fan-out on the same worker) must run in a single
/// visitor pass, coalescing roots on the same worker into one multi-root LogicalPlan iff their local DAGs
/// share an operator while keeping disjoint fragments separate.
TEST_F(QueryDecompositionTest, MultiRootPlanSharesSubgraphAndCoalescesOnlyConnectedRoots)
{
    const Host worker1{"worker-1"};
    const Host worker2{"worker-2"};
    const auto topology = makeLinearTopology({worker1, worker2});
    auto catalog = std::make_shared<TestDecompositionCatalog>(topology);
    const auto schema = utils.createSchema({"a", "b"});

    /// Connected sub-DAG on W1: shared feeds local sink1 on W1 AND remote sink2 on W2.
    const auto sourceShared = placeOn(utils.createSource("src_shared", schema), worker1, schema);
    const auto shared = placeOn(makeFilter(sourceShared, "a", "1"), worker1, schema);
    const auto localBranch = placeOn(makeFilter(shared, "b", "2"), worker1, schema);
    const auto sink1OnW1 = placeOn(utils.createSink(localBranch, "out1", schema), worker1, schema);

    const auto remoteBranch = placeOn(makeFilter(shared, "b", "3"), worker2, schema);
    const auto sink2OnW2 = placeOn(utils.createSink(remoteBranch, "out2", schema), worker2, schema);

    /// Disjoint sub-DAG also on W1: must remain its own independent single-root LogicalPlan.
    const auto disjointSource = placeOn(utils.createSource("src_disjoint", schema), worker1, schema);
    const auto sink3DisjointOnW1 = placeOn(utils.createSink(disjointSource, "out3", schema), worker1, schema);

    const QueryDecomposer decomposer{catalog, topology, defaultNetworkConfig()};
    const auto plansByNode = decomposer.decompose(utils.createPlan(std::vector<LogicalOperator>{sink1OnW1, sink2OnW2, sink3DisjointOnW1}));

    ASSERT_EQ(plansByNode.at(worker2).size(), 1U);
    ASSERT_EQ(plansByNode.at(worker2).front().getRootOperators().size(), 1U);

    /// W1 has 3 roots total (NetworkSink_to_W2(shared), sink1OnW1(localBranch(shared)), and sink3DisjointOnW1),
    /// which must coalesce into 2 LogicalPlans: one 2-root connected plan and one 1-root disjoint plan.
    ASSERT_EQ(plansByNode.at(worker1).size(), 2U);
    const auto& connectedPlan = plansByNode.at(worker1).at(0);
    const auto& disjointPlan = plansByNode.at(worker1).at(1);

    ASSERT_EQ(connectedPlan.getRootOperators().size(), 2U);
    /// Root 0 is NetworkSink(shared); Root 1 is sink1OnW1(localBranch(shared)). Both must share `shared` by pointer.
    const auto sharedFromNetSink = connectedPlan.getRootOperators().at(0).getChildren().at(0);
    const auto sharedFromLocalSink = connectedPlan.getRootOperators().at(1).getChildren().at(0).getChildren().at(0);
    EXPECT_EQ(sharedFromNetSink, shared);
    EXPECT_EQ(sharedFromLocalSink, shared);

    ASSERT_EQ(disjointPlan.getRootOperators().size(), 1U);
    EXPECT_EQ(disjointPlan.getRootOperators().front(), sink3DisjointOnW1);
}

}

/// NOLINTEND(bugprone-unchecked-optional-access)
}
