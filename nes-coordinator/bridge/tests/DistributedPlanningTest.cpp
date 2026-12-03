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
#include <cstddef>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <Async/HandoffChannel.hpp>
#include <Configurations/Util.hpp>
#include <DataTypes/DataType.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <SQLQueryParser/AntlrSQLQueryParser.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Sinks/HandoffSinkConfig.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <nes-coordinator-bridge/planner.h>
#include <nes-coordinator-bridge/test_context.h>
#include <rust/cxx.h>
#include <AsyncDelayLogicalOperator.hpp>
#include <BaseUnitTest.hpp>
#include <CatalogBridge.hpp>
#include <ErrorHandling.hpp>
#include <PlannerBridge.hpp>
#include <QueryOptimizer.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SerializableQueryPlan.pb.h>
#include <SqlPlanner.hpp>

namespace NES
{
namespace
{
/// Owns the transaction of a test's catalog, so the catalog exists for as long as the test plans against it.
struct PlanningScenario
{
    rust::Box<Bridge::TestPlanningTransaction> context;
    std::string query;

    [[nodiscard]] OptimizedPlan optimizeFull() const
    {
        auto [statement, globalPlan, fragments]
            = SqlPlanner{std::make_shared<CatalogBridge>(context->context()), defaultConfiguration<QueryOptimizerConfiguration>(), std::nullopt}
                  .plan(query);
        (void)statement;
        std::unordered_map<Host, std::vector<LogicalPlan>> plansByHost;
        for (auto& [host, plan, numOperators] : fragments)
        {
            (void)numOperators;
            plansByHost[host].push_back(std::move(plan));
        }
        INVARIANT(globalPlan.has_value(), "Expected SqlPlanner::plan to produce a global plan for query");
        return OptimizedPlan{
            .globalPlan = std::move(*globalPlan),
            .localPlans = std::move(plansByHost),
        };
    }

    [[nodiscard]] std::unordered_map<Host, std::vector<LogicalPlan>> optimize() const { return optimizeFull().localPlans; }

    [[nodiscard]] QueryOptimizer makeOptimizer() const
    {
        return QueryOptimizer{defaultConfiguration<QueryOptimizerConfiguration>(), std::make_shared<CatalogBridge>(context->context())};
    }
};

/// Creates an in-memory catalog, runs every statement of `setupSql` on it, and pairs it with `query`.
/// The setup statements go through the same planning call as in production.
PlanningScenario loadAndBind(const std::string_view setupSql, const std::string_view query)
{
    auto context = Bridge::create_test_planner_context();
    const auto statements = unwrapOrThrow(AntlrSQLQueryParser::splitStatements(setupSql));
    const Bridge::PlannerBridge planner{.config = defaultConfiguration<QueryOptimizerConfiguration>(), .mode = Bridge::WorkerMode::Remote};
    for (const auto& statement : statements)
    {
        context->execute_setup_statement(planner.plan(context->context(), statement).statement_json);
    }
    return PlanningScenario{.context = std::move(context), .query = std::string{query}};
}
}

class DistributedPlanningTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("DistributedPlanning.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup DistributedPlanning class.");
    }

    static void TearDownTestSuite() { NES_INFO("Tear down DistributedPlanning class."); }
};

///NOLINTBEGIN(bugprone-unchecked-optional-access, readability-identifier-length)
TEST_F(DistributedPlanningTest, BasicPlacementSingleNode)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'localhost:8080' SET ('localhost:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('localhost:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID SET ('localhost:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM mock_source WHERE a > b INTO mock_sink");
    const auto plan = prepared.optimize();

    const LogicalPlan localPlan = plan.at(Host{"localhost:8080"}).front();
    const auto root = localPlan.getRootOperators();
    EXPECT_TRUE(root.size() == 1);
    const auto sink = root.back().tryGetAs<SinkLogicalOperator>();
    ASSERT_TRUE(sink.has_value());
    EXPECT_EQ(sink->get().getSinkDescriptor()->getSinkType(), "VOID");
    const auto leaf = getLeafOperators(localPlan);
    EXPECT_TRUE(leaf.size() == 1);
    const auto source = leaf.back().tryGetAs<SourceDescriptorLogicalOperator>();
    ASSERT_TRUE(source.has_value());
    EXPECT_EQ(source->get().getSourceDescriptor().getSourceType(), Identifier::parse("FILE"));
}

TEST_F(DistributedPlanningTest, BasicPlacementTwoNodes)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 1 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM mock_source WHERE a > b INTO mock_sink");
    const auto plan = prepared.optimize();

    const auto sourceNodePlan = plan.at(Host{"source-node:8080"}).front();
    const auto root = sourceNodePlan.getRootOperators();
    EXPECT_TRUE(root.size() == 1);
    const auto networkSink = root.back().tryGetAs<SinkLogicalOperator>();
    EXPECT_TRUE(networkSink.has_value());
    EXPECT_EQ(networkSink->get().getSinkDescriptor()->getSinkType(), "NETWORK");
    const auto sources = getOperatorByType<SourceDescriptorLogicalOperator>(sourceNodePlan);
    EXPECT_TRUE(sources.size() == 1);
    EXPECT_EQ(sources.front().get().getSourceDescriptor().getSourceType(), Identifier::parse("FILE"));

    const auto sinkNodePlan = plan.at(Host{"sink-node:8080"}).front();
    const auto leaf = getLeafOperators(sinkNodePlan);
    EXPECT_TRUE(leaf.size() == 1);
    const auto networkSource = leaf.back().tryGetAs<SourceDescriptorLogicalOperator>();
    EXPECT_TRUE(networkSource.has_value());
    EXPECT_EQ(networkSource->get().getSourceDescriptor().getSourceType(), Identifier::parse("NETWORK"));
}

TEST_F(DistributedPlanningTest, JoinPlacementWithOneSelection)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node0:8080' SET ('source-node0:9090' AS DATA, 10 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node1:8080' SET ('source-node1:9090' AS DATA, 10 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node0:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (start UINT64 NOT NULL, end UINT64 NOT NULL, ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID
            SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT * FROM stream0) INNER JOIN (SELECT * FROM stream1 WHERE a < b) ON id0 = id1 WINDOW TUMBLING (ts0, ts1, "
        "size 1 sec) INTO sink");
    const auto plan = prepared.optimize();

    const auto sourceNode0Plan = plan.at(Host{"source-node0:8080"}).front();
    EXPECT_EQ(flatten(sourceNode0Plan).size(), 3);
    EXPECT_EQ(getLeafOperators(sourceNode0Plan).size(), 1);
    EXPECT_EQ(
        getLeafOperators(sourceNode0Plan)
            .front()
            .getAs<SourceDescriptorLogicalOperator>()
            .get()
            .getSourceDescriptor()
            .getLogicalSourceName(),
        Identifier::parse("STREAM0"));
    EXPECT_EQ(sourceNode0Plan.getRootOperators().size(), 1);
    EXPECT_EQ(sourceNode0Plan.getRootOperators().front().getAs<SinkLogicalOperator>().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sourceNode1Plan = plan.at(Host{"source-node1:8080"}).front();
    EXPECT_EQ(flatten(sourceNode1Plan).size(), 4);
    EXPECT_EQ(getLeafOperators(sourceNode1Plan).size(), 1);
    EXPECT_EQ(
        getLeafOperators(sourceNode1Plan)
            .front()
            .getAs<SourceDescriptorLogicalOperator>()
            .get()
            .getSourceDescriptor()
            .getLogicalSourceName(),
        Identifier::parse("STREAM1"));
    EXPECT_EQ(sourceNode1Plan.getRootOperators().size(), 1);
    EXPECT_EQ(sourceNode1Plan.getRootOperators().front().getAs<SinkLogicalOperator>().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(sourceNode1Plan).size(), 1);

    const auto sinkNodePlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(flatten(sinkNodePlan).size(), 4);
    EXPECT_EQ(getLeafOperators(sinkNodePlan).size(), 2);
    EXPECT_EQ(
        getLeafOperators(sinkNodePlan).front().getAs<SourceDescriptorLogicalOperator>().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getLeafOperators(sinkNodePlan).at(1).getAs<SourceDescriptorLogicalOperator>().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(sinkNodePlan.getRootOperators().size(), 1);
    EXPECT_EQ(sinkNodePlan.getRootOperators().front().getAs<SinkLogicalOperator>().get().getSinkName(), Identifier::parse("SINK"));
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(sinkNodePlan).size(), 1);
}

TEST_F(DistributedPlanningTest, PlacementWithThreeNodes)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node0:8080' SET ('source-node0:9090' AS DATA, 4 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node1:8080' SET ('source-node1:9090' AS DATA, 3 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, c UINT64 NOT NULL, d UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node0:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (start UINT64 NOT NULL, end UINT64 NOT NULL, ts0 UINT64 NOT NULL, a UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, c UINT64 NOT NULL, d UINT64 NOT NULL) TYPE VOID
            SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT ts0, a, id0 FROM stream0 WHERE a != b) INNER JOIN (SELECT * FROM stream1 WHERE c < d) ON id0 = id1 WINDOW "
        "TUMBLING (ts0, ts1, size 1 sec) INTO sink");
    const auto plan = prepared.optimize();

    const auto plan0 = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan0).size(), 1);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan0).size(), 2);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(plan0).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(plan0).at(1).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(plan0).size(), 1);
    EXPECT_EQ(flatten(plan0).size(), 4);

    const auto plan1 = plan.at(Host{"source-node0:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<ProjectionLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(flatten(plan1).size(), 5);

    const auto plan2 = plan.at(Host{"source-node1:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan2).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(flatten(plan2).size(), 4);
}

TEST_F(DistributedPlanningTest, JoinPlacementWithLimitedCapacity)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node0:8080' SET ('source-node0:9090' AS DATA, 10 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node1:8080' SET ('source-node1:9090' AS DATA, 1 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node0:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (start UINT64 NOT NULL, end UINT64 NOT NULL, ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID
            SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT * FROM stream0) INNER JOIN (SELECT * FROM stream1 WHERE a < b) ON id0 = id1 WINDOW TUMBLING (ts0, ts1, "
        "size 1 sec) INTO sink");
    const auto plan = prepared.optimize();

    const auto plan0 = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan0).size(), 1);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan0).size(), 2);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(plan0).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(plan0).at(1).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(plan0).size(), 1);
    EXPECT_EQ(flatten(plan0).size(), 5);

    const auto plan1 = plan.at(Host{"source-node0:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(plan1).size(), 1);
    EXPECT_EQ(flatten(plan1).size(), 3);

    const auto plan2 = plan.at(Host{"source-node1:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(plan2).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(plan2).size(), 1);
    EXPECT_EQ(flatten(plan2).size(), 3);
}

TEST_F(DistributedPlanningTest, JoinPlacementWithLimitedCapacityOnTwoNodes)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 3 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (start UINT64 NOT NULL, end UINT64 NOT NULL, ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID
            SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT * FROM stream0) INNER JOIN (SELECT * FROM stream1 WHERE a < b) ON id0 = id1 WINDOW TUMBLING (ts0, ts1, "
        "size 1 sec) INTO sink");
    const auto plan = prepared.optimize();

    const auto sinkPlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).front().get().getSinkDescriptor()->getSinkType(), "VOID");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).size(), 2);
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(flatten(sinkPlan).size(), 4);

    const auto sourcePlan1 = plan.at(Host{"source-node:8080"}).front();
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan1).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(flatten(sourcePlan1).size(), 3);

    const auto sourcePlan2 = plan.at(Host{"source-node:8080"}).at(1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan2).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan2).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(flatten(sourcePlan2).size(), 4);
}

TEST_F(DistributedPlanningTest, FourWayJoin)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'host1:8080' SET ('host1:9090' AS DATA, 5 AS "MAX_OPERATORS", 'host2:8080' AS "DOWNSTREAM");
        CREATE WORKER 'host2:8080' SET ('host2:9090' AS DATA, 255 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream (id UINT64 NOT NULL, value UINT64 NOT NULL, ts UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream2 (id2 UINT64 NOT NULL, value2 UINT64 NOT NULL, ts2 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream4 (id4 UINT64 NOT NULL, value4 UINT64 NOT NULL, ts4 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream4_1 (id4_1 UINT64 NOT NULL, value4_1 UINT64 NOT NULL, ts4_1 UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File
            SET ('host1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream2 TYPE File
            SET ('host1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream4 TYPE File
            SET ('host1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream4_1 TYPE File
            SET ('host1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sinkStreamStream2Stream4Stream4_1
            (start UINT64 NOT NULL, end UINT64 NOT NULL, start2 UINT64 NOT NULL, end2 UINT64 NOT NULL, start1 UINT64 NOT NULL, end1 UINT64 NOT NULL, id UINT64 NOT NULL, value UINT64 NOT NULL, ts UINT64 NOT NULL,
             id2 UINT64 NOT NULL, value2 UINT64 NOT NULL, ts2 UINT64 NOT NULL, id4 UINT64 NOT NULL, value4 UINT64 NOT NULL, ts4 UINT64 NOT NULL, id4_1 UINT64 NOT NULL, value4_1 UINT64 NOT NULL, ts4_1 UINT64 NOT NULL)
            TYPE VOID SET ('host2:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        R"(SELECT * FROM (
            SELECT * FROM (
              SELECT start as start2, end as end2, start1, end1, id, value, ts, id2, value2, ts2, id4, value4, ts4
              FROM (
                SELECT * FROM (
                  SELECT start as start1, end as end1, id, value, ts, id2, value2, ts2
                  FROM (
                    SELECT * FROM (SELECT * FROM stream)
                    INNER JOIN (SELECT * FROM stream2) ON id = id2 WINDOW TUMBLING (ts, ts2, size 1 sec)
                  )
                )
                INNER JOIN (SELECT * FROM stream4) ON id = id4 WINDOW TUMBLING (ts, ts4, size 1 sec)
              )
            )
            INNER JOIN (SELECT * FROM stream4_1) ON id = id4_1 WINDOW TUMBLING (ts, ts4_1, size 1 sec)
          )
          INTO sinkStreamStream2Stream4Stream4_1)");
    const auto plan = prepared.optimize();

    for (const auto& [node, plans] : plan)
    {
        for (const auto& localPlan : plans)
        {
            NES_DEBUG("Plan on node {}: \n{}", node, localPlan);
        }
    }
}

TEST_F(DistributedPlanningTest, BridgePlacement)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 10 AS "MAX_OPERATORS", 'intermediate-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node:8080' SET ('intermediate-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream INTO sink");
    const auto plan = prepared.optimize();

    const auto sourcePlan = plan.at(Host{"source-node:8080"}).front();
    EXPECT_EQ(flatten(sourcePlan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediatePlan = plan.at(Host{"intermediate-node:8080"}).front();
    EXPECT_EQ(flatten(intermediatePlan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sinkPlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(flatten(sinkPlan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).front().get().getSinkDescriptor()->getSinkType(), "VOID");
}

TEST_F(DistributedPlanningTest, LongBridgePlacement)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'intermediate-node0:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node0:8080'
            SET ('intermediate-node0:9090' AS DATA, 0 AS "MAX_OPERATORS", 'intermediate-node1:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node1:8080'
            SET ('intermediate-node1:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 0 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream INTO sink");
    const auto plan = prepared.optimize();

    const auto sourcePlan = plan.at(Host{"source-node:8080"}).front();
    EXPECT_EQ(flatten(sourcePlan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediatePlan0 = plan.at(Host{"intermediate-node0:8080"}).front();
    EXPECT_EQ(flatten(intermediatePlan0).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan0).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan0).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan0).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan0).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediatePlan1 = plan.at(Host{"intermediate-node1:8080"}).front();
    EXPECT_EQ(flatten(intermediatePlan1).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan1).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan1).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sinkPlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(flatten(sinkPlan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).front().get().getSinkDescriptor()->getSinkType(), "VOID");
}

TEST_F(DistributedPlanningTest, BridgePlacementJoin)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 3 AS "MAX_OPERATORS", 'intermediate-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node:8080' SET ('intermediate-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (start UINT64 NOT NULL, end UINT64 NOT NULL, ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL, a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID
            SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT * FROM stream0) INNER JOIN (SELECT * FROM stream1 WHERE a < b) ON id0 = id1 WINDOW TUMBLING (ts0, ts1, "
        "size 1 sec) INTO sink");
    const auto plan = prepared.optimize();

    const auto sourcePlan1 = plan.at(Host{"source-node:8080"}).front();
    EXPECT_EQ(flatten(sourcePlan1).size(), 3);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan1).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sourcePlan2 = plan.at(Host{"source-node:8080"}).at(1);
    EXPECT_EQ(flatten(sourcePlan2).size(), 4);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourcePlan2).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<SelectionLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourcePlan2).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediatePlan1 = plan.at(Host{"intermediate-node:8080"}).front();
    EXPECT_EQ(flatten(intermediatePlan1).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan1).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan1).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan1).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan1).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediatePlan2 = plan.at(Host{"intermediate-node:8080"}).at(1);
    EXPECT_EQ(flatten(intermediatePlan2).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan2).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediatePlan2).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan2).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediatePlan2).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sinkPlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(flatten(sinkPlan).size(), 4);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).size(), 2);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).at(1).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).front().get().getSinkDescriptor()->getSinkType(), "VOID");
}

TEST_F(DistributedPlanningTest, ComplexJoinQuery)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node0:8080' SET ('source-node0:9090' AS DATA, 3 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node1:8080' SET ('source-node1:9090' AS DATA, 1 AS "MAX_OPERATORS", 'intermediate-node0:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node2:8080' SET ('source-node2:9090' AS DATA, 0 AS "MAX_OPERATORS", 'intermediate-node1:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node0:8080' SET ('intermediate-node0:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node1:8080' SET ('intermediate-node1:9090' AS DATA, 1 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 6 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream0 (ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream1 (ts1 UINT64 NOT NULL, id1 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream2 (ts2 UINT64 NOT NULL, id2 UINT64 NOT NULL);
        CREATE LOGICAL SOURCE stream3 (ts3 UINT64 NOT NULL, id3 UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream0 TYPE File
            SET ('source-node0:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream1 TYPE File
            SET ('source-node0:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream2 TYPE File
            SET ('source-node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream3 TYPE File
            SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink
            (start UINT64 NOT NULL, end UINT64 NOT NULL, start2 UINT64 NOT NULL, end2 UINT64 NOT NULL, start1 UINT64 NOT NULL, end1 UINT64 NOT NULL, ts0 UINT64 NOT NULL, id0 UINT64 NOT NULL, ts1 UINT64 NOT NULL,
             id1 UINT64 NOT NULL, ts2 UINT64 NOT NULL, id2 UINT64 NOT NULL, ts3 UINT64 NOT NULL, id3 UINT64 NOT NULL)
            TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        R"(SELECT * FROM (
            SELECT * FROM (
              SELECT start as start2, end as end2, start1, end1, ts0, id0, ts1, id1, ts2, id2
              FROM (
                SELECT * FROM (
                  SELECT start as start1, end as end1, ts0, id0, ts1, id1
                  FROM (
                    SELECT * FROM (SELECT * FROM stream0)
                    INNER JOIN (SELECT * FROM stream1) ON id0 = id1 WINDOW TUMBLING (ts0, ts1, size 1 sec)
                  )
                )
                INNER JOIN (SELECT * FROM stream2) ON id1 = id2 WINDOW TUMBLING (ts0, ts2, size 1 sec)
              )
            )
            INNER JOIN (SELECT * FROM stream3) ON id2 = id3 WINDOW TUMBLING (ts0, ts3, size 1 sec)
          )
          INTO sink)");
    const auto plan = prepared.optimize();

    for (const auto& [node, localPlans] : plan)
    {
        for (const auto& localPlan : localPlans)
        {
            NES_DEBUG("Plan on node {}: \n{}", node, localPlan);
        }
    }
    const auto sourceNode0Plan = plan.at(Host{"source-node0:8080"}).front();
    EXPECT_EQ(flatten(sourceNode0Plan).size(), 6);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourceNode0Plan).size(), 2);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourceNode0Plan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourceNode0Plan).at(1).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(sourceNode0Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourceNode0Plan).size(), 2);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourceNode0Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourceNode0Plan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sourceNode1Plan = plan.at(Host{"source-node1:8080"}).front();
    EXPECT_EQ(flatten(sourceNode1Plan).size(), 3);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sourceNode1Plan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sourceNode1Plan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("FILE"));
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sourceNode1Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourceNode1Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sourceNode1Plan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sourceNode2Plan = plan.at(Host{"source-node2:8080"}).front();
    EXPECT_EQ(flatten(sourceNode2Plan).size(), 2);

    const auto intermediateNode0Plan = plan.at(Host{"intermediate-node0:8080"}).front();
    EXPECT_EQ(flatten(intermediateNode0Plan).size(), 2);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediateNode0Plan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediateNode0Plan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediateNode0Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediateNode0Plan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto intermediateNode1Plan = plan.at(Host{"intermediate-node1:8080"}).front();
    EXPECT_EQ(flatten(intermediateNode1Plan).size(), 3);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(intermediateNode1Plan).size(), 1);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(intermediateNode1Plan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(intermediateNode1Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediateNode1Plan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(intermediateNode1Plan).front().get().getSinkDescriptor()->getSinkType(), "NETWORK");

    const auto sinkPlan = plan.at(Host{"sink-node:8080"}).front();
    EXPECT_EQ(flatten(sinkPlan).size(), 8);
    EXPECT_EQ(getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).size(), 3);
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).front().get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).at(1).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(
        getOperatorByType<SourceDescriptorLogicalOperator>(sinkPlan).at(2).get().getSourceDescriptor().getSourceType(),
        Identifier::parse("NETWORK"));
    EXPECT_EQ(getOperatorByType<JoinLogicalOperator>(sinkPlan).size(), 2);
    EXPECT_EQ(getOperatorByType<ProjectionLogicalOperator>(sinkPlan).size(), 2);
    /// The optimizer places every watermark assigner upstream of the sink node:
    /// two on source-node0, the one of stream2 on source-node1, and the one of stream3 on intermediate-node1.
    EXPECT_EQ(getOperatorByType<EventTimeWatermarkAssignerLogicalOperator>(sinkPlan).size(), 0);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).size(), 1);
    EXPECT_EQ(getOperatorByType<SinkLogicalOperator>(sinkPlan).front().get().getSinkDescriptor()->getSinkType(), "VOID");
}

TEST_F(DistributedPlanningTest, Disconnected)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 10 AS "MAX_OPERATORS", 'intermediate-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node:8080' SET ('intermediate-node:9090' AS DATA, 0 AS "MAX_OPERATORS");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream INTO sink");
    try
    {
        const auto _ = prepared.optimize();
        FAIL() << "Expected Exception";
    }
    catch (const Exception& e)
    {
        EXPECT_EQ(e.code(), ErrorCode::PlacementFailure);
        EXPECT_TRUE(std::string_view{e.what()}.contains("topology is not connected"))
            << "Expected 'topology is not connected' in: " << e.what();
        EXPECT_TRUE(std::string_view{e.what()}.contains("No path from source worker"))
            << "Expected 'No path from source worker' in: " << e.what();
    }
}

TEST_F(DistributedPlanningTest, NotEnoughCapacities)
{
    /// The projection `a * 2 AS a` stops the optimizer from pushing the outer predicate `b > a` down and merging it with the inner `a > b`.
    /// The merged plan would have fewer operators, and the test depends on a plan that exceeds the capacity of one operator.
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 1 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL, b UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL, b UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM (SELECT a * UINT64(2) AS a, b FROM mock_source WHERE a > b) WHERE b > a INTO mock_sink");
    try
    {
        const auto _ = prepared.optimize();
        FAIL() << "Expected Exception";
    }
    catch (const Exception& e)
    {
        EXPECT_EQ(e.code(), ErrorCode::PlacementFailure);
        EXPECT_TRUE(std::string_view{e.what()}.contains("capacity constraints")) << "Expected 'capacity constraints' in: " << e.what();
    }
}

TEST_F(DistributedPlanningTest, MultiplePhysicalSources)
{
    /// One logical source has 9 physical sources: 4 on source-node and 5 on source-node2.
    /// The intermediate node has no capacity, so the planner places the union on the sink node.
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'source-node2:8080' SET ('source-node2:9090' AS DATA, 10 AS "MAX_OPERATORS", 'intermediate-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 10 AS "MAX_OPERATORS", 'intermediate-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'intermediate-node:8080' SET ('intermediate-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('source-node2:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream INTO sink");
    const auto plan = prepared.optimize();

    const auto sinkPlans = plan.at(Host{"sink-node:8080"});
    ASSERT_EQ(sinkPlans.size(), 1);
    EXPECT_EQ(flatten(sinkPlans.front()).size(), 9 + 1 + 1);

    const auto intermediatePlans = plan.at(Host{"intermediate-node:8080"});
    ASSERT_EQ(intermediatePlans.size(), 9);
    EXPECT_EQ(flatten(intermediatePlans.front()).size(), 2);

    const auto source2Plans = plan.at(Host{"source-node2:8080"});
    ASSERT_EQ(source2Plans.size(), 5);
    EXPECT_EQ(flatten(source2Plans.front()).size(), 2);

    const auto sourcePlans = plan.at(Host{"source-node:8080"});
    ASSERT_EQ(sourcePlans.size(), 4);
}

TEST_F(DistributedPlanningTest, DeploymentWithCycle)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'node1:8080' SET ('node1:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node2:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node2:8080' SET ('node2:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node3:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node3:8080' SET ('node3:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node4:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node4:8080' SET ('node4:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node1:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('node3:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream WHERE ts > 100 INTO sink");

    const auto plan = prepared.optimize();

    const auto plan1 = plan.at(Host{"node1:8080"});
    const auto plan2 = plan.at(Host{"node2:8080"});
    const auto plan3 = plan.at(Host{"node3:8080"});

    ASSERT_TRUE(plan1.size() == 1);
    ASSERT_EQ(plan1.at(0).getRootOperators().size(), 1);
    auto plan1op0 = plan1.at(0).getRootOperators().at(0);
    ASSERT_TRUE(plan1op0.tryGetAs<SinkLogicalOperator>());
    auto plan1op1 = plan1op0.getChildren().at(0);
    ASSERT_TRUE(plan1op1.tryGetAs<SelectionLogicalOperator>());
    auto plan1op2 = plan1op1.getChildren().at(0);
    ASSERT_TRUE(plan1op2.tryGetAs<SourceDescriptorLogicalOperator>());


    ASSERT_TRUE(plan2.size() == 1);
    ASSERT_EQ(plan2.at(0).getRootOperators().size(), 1);
    auto plan2op0 = plan2.at(0).getRootOperators().at(0);
    ASSERT_TRUE(plan2op0.tryGetAs<SinkLogicalOperator>());
    auto plan2op1 = plan2op0.getChildren().at(0);
    ASSERT_TRUE(plan2op1.tryGetAs<SourceDescriptorLogicalOperator>());

    ASSERT_TRUE(plan3.size() == 1);
    ASSERT_EQ(plan3.at(0).getRootOperators().size(), 1);
    auto plan3op0 = plan3.at(0).getRootOperators().at(0);
    ASSERT_TRUE(plan3op0.tryGetAs<SinkLogicalOperator>());
    auto plan3op1 = plan3op0.getChildren().at(0);
    ASSERT_TRUE(plan3op1.tryGetAs<SourceDescriptorLogicalOperator>());

    ASSERT_FALSE(plan.contains(Host{"node4:8080"}));
}

TEST_F(DistributedPlanningTest, DeploymentWithFullyConnectedGraph)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'node1:8080' SET ('node1:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node2:8080' AS "DOWNSTREAM", 'node3:8080' AS "DOWNSTREAM", 'node4:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node2:8080' SET ('node2:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node3:8080' AS "DOWNSTREAM", 'node4:8080' AS "DOWNSTREAM", 'node1:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node3:8080' SET ('node3:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node4:8080' AS "DOWNSTREAM", 'node1:8080' AS "DOWNSTREAM", 'node2:8080' AS "DOWNSTREAM");
        CREATE WORKER 'node4:8080' SET ('node4:9090' AS DATA, 10 AS "MAX_OPERATORS", 'node1:8080' AS "DOWNSTREAM", 'node2:8080' AS "DOWNSTREAM", 'node3:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE stream (ts UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR stream TYPE File SET ('node1:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK sink (ts UINT64 NOT NULL) TYPE VOID SET ('node3:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT * FROM stream WHERE ts > 100 INTO sink");

    const auto plan = prepared.optimize();

    ASSERT_TRUE(plan.contains(Host{"node1:8080"}));
    ASSERT_TRUE(plan.contains(Host{"node3:8080"}));
    ASSERT_FALSE(plan.contains(Host{"node2:8080"}));
    ASSERT_FALSE(plan.contains(Host{"node4:8080"}));
}

namespace
{
struct AsyncChannels
{
    std::vector<std::shared_ptr<HandoffChannel>> sources;
    std::vector<std::shared_ptr<HandoffChannel>> sinks;
};

AsyncChannels extractAsyncChannels(const std::vector<LogicalPlan>& plans)
{
    AsyncChannels channels;
    for (const auto& plan : plans)
    {
        std::unordered_set<LogicalOperator> visitedSources;
        for (const auto& source : getOperatorByType<SourceDescriptorLogicalOperator>(plan))
        {
            if (!visitedSources.insert(source).second)
            {
                continue;
            }
            const auto& descriptor = source.get().getSourceDescriptor();
            if (descriptor.getSourceType() == Identifier::parse("ASYNC"))
            {
                channels.sources.push_back(descriptor.getPluginData().getAs<AsyncSourceConfig>().channel);
            }
        }
        std::unordered_set<LogicalOperator> visitedSinks;
        for (const auto& sink : getOperatorByType<SinkLogicalOperator>(plan))
        {
            if (!visitedSinks.insert(sink).second)
            {
                continue;
            }
            const auto& descriptor = sink.get().getSinkDescriptor();
            if (descriptor->getSinkType() == "HANDOFF")
            {
                channels.sinks.push_back(descriptor->getPluginData().getAs<HandoffSinkConfig>().channel);
            }
        }
    }
    return channels;
}

std::vector<SerializableQueryPlan> serializeAsyncPlans(const std::vector<LogicalPlan>& plans)
{
    std::vector<SerializableQueryPlan> serialized;
    serialized.reserve(plans.size());
    for (const auto& plan : plans)
    {
        serialized.push_back(QueryPlanSerializationUtil::serializeQueryPlan(plan));
    }
    return serialized;
}

std::vector<LogicalPlan> deserializeAsyncPlans(const std::vector<SerializableQueryPlan>& serialized, bool reverse)
{
    std::vector<LogicalPlan> plans;
    plans.reserve(serialized.size());
    for (size_t index = 0; index < serialized.size(); ++index)
    {
        const auto position = reverse ? serialized.size() - index - 1 : index;
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) position is a bounded forward or reverse index
        plans.push_back(QueryPlanSerializationUtil::deserializeQueryPlan(serialized[position]));
    }
    return plans;
}
}

TEST_F(DistributedPlanningTest, AsyncDecompositionFusesStagesWithoutMergingSyntacticInvocations)
{
    constexpr std::string_view setupSql = R"(
        CREATE WORKER 'localhost:8080' SET ('localhost:9090' AS DATA, 100 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('localhost:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL) TYPE VOID SET ('localhost:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
    )";
    const std::vector<std::pair<std::string, size_t>> cases{
        {"SELECT ASYNC_DELAY(a, 1) + ASYNC_DELAY(a, 1) AS a FROM mock_source INTO mock_sink", 2},
        {"SELECT ASYNC_DELAY(ASYNC_DELAY(a, 1), 1) + ASYNC_DELAY(ASYNC_DELAY(a, 1), 1) AS a FROM mock_source INTO mock_sink", 4},
        /// Parser-generated copies of one lhs retain one occurrence, including nested pure expressions.
        {"SELECT a FROM mock_source WHERE ASYNC_DELAY(a, 0) BETWEEN 1 AND 2 INTO mock_sink", 1},
        {"SELECT a FROM mock_source WHERE ASYNC_DELAY(a, 0) IN (1, 2) INTO mock_sink", 1},
        {"SELECT a FROM mock_source WHERE (ASYNC_DELAY(a, 0) + 1) IN (2, 3) INTO mock_sink", 1},
        {"SELECT a FROM (SELECT a, ASYNC_DELAY(a, 1) AS discarded FROM mock_source) INTO mock_sink", 1},
        {"SELECT produced + produced AS a FROM (SELECT ASYNC_DELAY(a, 1) AS produced FROM mock_source) INTO mock_sink", 1}};
    for (const auto& [query, occurrences] : cases)
    {
        SCOPED_TRACE(query);
        const auto prepared = loadAndBind(setupSql, query);
        const auto distributed = prepared.optimize();
        const auto& plans = distributed.at(Host{"localhost:8080"});
        EXPECT_EQ(plans.size(), 2);
        const auto channels = extractAsyncChannels(plans);
        ASSERT_EQ(channels.sources.size(), 1);
        ASSERT_EQ(channels.sinks.size(), 1);
        size_t callCount = 0;
        for (const auto& fragment : plans)
        {
            for (const auto& source : getOperatorByType<SourceDescriptorLogicalOperator>(fragment))
            {
                const auto& descriptor = source->getSourceDescriptor();
                if (descriptor.getSourceType() == Identifier::parse("ASYNC"))
                {
                    const auto& graph = descriptor.getPluginData().getAs<AsyncSourceConfig>().calls;
                    callCount += graph.getCalls().size();
                    EXPECT_EQ(graph.getRequiredCalls().size(), graph.getCalls().size());
                    for (size_t index = 0; index < graph.getCalls().size(); ++index)
                    {
                        EXPECT_EQ(std::ranges::count(graph.getCalls(), graph.getCalls().at(index)), 1);
                    }
                }
            }
        }
        EXPECT_EQ(callCount, occurrences);
        for (const auto& channel : channels.sources)
        {
            EXPECT_EQ(std::ranges::count(channels.sources, channel), 1);
            EXPECT_EQ(std::ranges::count(channels.sinks, channel), 1);
        }
    }
}

TEST_F(DistributedPlanningTest, AsyncSerializationRendezvousAcrossIndependentFragmentsInEitherOrder)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'localhost:8080' SET ('localhost:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('localhost:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL) TYPE VOID SET ('localhost:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT ASYNC_DELAY(a, 1) AS a FROM mock_source INTO mock_sink");
    const auto plans = prepared.optimize().at(Host{"localhost:8080"});
    ASSERT_EQ(plans.size(), 2);
    const auto original = extractAsyncChannels(plans);
    ASSERT_EQ(original.sources.size(), 1);
    ASSERT_EQ(original.sinks.size(), 1);
    ASSERT_NE(original.sources.front(), nullptr);
    EXPECT_EQ(original.sources.front(), original.sinks.front());
    EXPECT_GT(original.sources.front()->getCapacity().get(), 0);
    const auto serialized = serializeAsyncPlans(plans);

    for (const bool reverse : {false, true})
    {
        SCOPED_TRACE(reverse ? "reverse deserialization" : "forward deserialization");
        const auto restored = deserializeAsyncPlans(serialized, reverse);
        const auto channels = extractAsyncChannels(restored);
        ASSERT_EQ(channels.sources.size(), 1);
        ASSERT_EQ(channels.sinks.size(), 1);
        const auto& sourceChannel = channels.sources.front();
        const auto& sinkChannel = channels.sinks.front();
        ASSERT_NE(sourceChannel, nullptr);
        ASSERT_NE(sinkChannel, nullptr);
        EXPECT_NE(sourceChannel, sinkChannel);
        EXPECT_EQ(sourceChannel->getId(), original.sources.front()->getId());
        EXPECT_EQ(sinkChannel->getId(), original.sinks.front()->getId());
        EXPECT_EQ(sourceChannel->getCapacity(), original.sources.front()->getCapacity());
        auto sender = sinkChannel->takeSender();
        auto receiver = sourceChannel->takeReceiver();
        sender.close();
        EXPECT_TRUE(receiver.exhausted());
    }
}

TEST_F(DistributedPlanningTest, SharedAsyncSubplanWithinSingleFragmentSharesOneChannel)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'localhost:8080' SET ('localhost:9090' AS DATA, 30 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('localhost:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL) TYPE VOID SET ('localhost:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT a FROM mock_source INTO mock_sink");
    const auto baseline = prepared.optimize();
    const auto local = baseline.at(Host{"localhost:8080"}).front();
    const auto sink = local.getRootOperators().front().getAs<SinkLogicalOperator>();
    const auto source = getLeafOperators(local).front().withTraitSet(TraitSet{});
    const LogicalOperator shared = AsyncDelayLogicalOperator::create(
        source,
        FieldAccessLogicalFunction{source.getOutputSchema()[Identifier::parse("a")].value()},
        ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}, "0"});
    const std::vector<ProjectionLogicalOperator::UnboundProjection> fields{
        {Identifier::parse("a"), UnboundFieldAccessLogicalFunction{Identifier::parse("value")}}};
    const LogicalOperator left = ProjectionLogicalOperator::create(shared, fields, ProjectionLogicalOperator::Asterisk{false});
    const LogicalOperator right = ProjectionLogicalOperator::create(shared, fields, ProjectionLogicalOperator::Asterisk{false});
    const auto combined = UnionLogicalOperator::create({left, right});
    const LogicalPlan plan{INVALID_QUERY_ID, {SinkLogicalOperator::create(combined, sink->getSinkDescriptor().value())}};

    const auto distributed = prepared.makeOptimizer().optimize(plan);
    const auto& plans = distributed.localPlans.at(Host{"localhost:8080"});
    ASSERT_EQ(plans.size(), 2);
    const auto originalChannels = extractAsyncChannels(plans);
    ASSERT_EQ(originalChannels.sources.size(), 1);
    ASSERT_EQ(originalChannels.sinks.size(), 1);
    EXPECT_EQ(originalChannels.sources.front(), originalChannels.sinks.front());

    const auto serialized = serializeAsyncPlans(plans);
    const auto restored = deserializeAsyncPlans(serialized, false);
    const auto restoredChannels = extractAsyncChannels(restored);
    ASSERT_EQ(restoredChannels.sources.size(), 1);
    ASSERT_EQ(restoredChannels.sinks.size(), 1);
    EXPECT_EQ(restoredChannels.sources.front()->getId(), restoredChannels.sinks.front()->getId());
    auto sender = restoredChannels.sinks.front()->takeSender();
    auto receiver = restoredChannels.sources.front()->takeReceiver();
    sender.close();
    EXPECT_TRUE(receiver.exhausted());
}

TEST_F(DistributedPlanningTest, SharedAsyncSubplanAcrossWorkerFragmentsIsRejected)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 30 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 1 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (a UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT a FROM mock_source INTO mock_sink");
    const auto baseline = prepared.optimize();
    const auto sinkFragment = baseline.at(Host{"sink-node:8080"}).front();
    const auto sourceFragment = baseline.at(Host{"source-node:8080"}).front();
    const auto sink = sinkFragment.getRootOperators().front().getAs<SinkLogicalOperator>();
    const auto source = getLeafOperators(sourceFragment).front().withTraitSet(TraitSet{});
    const LogicalOperator shared = AsyncDelayLogicalOperator::create(
        source,
        FieldAccessLogicalFunction{source.getOutputSchema()[Identifier::parse("a")].value()},
        ConstantValueLogicalFunction{DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}, "0"});
    const std::vector<ProjectionLogicalOperator::UnboundProjection> fields{
        {Identifier::parse("a"), UnboundFieldAccessLogicalFunction{Identifier::parse("value")}}};
    const LogicalOperator left = ProjectionLogicalOperator::create(shared, fields, ProjectionLogicalOperator::Asterisk{false});
    const LogicalOperator right = ProjectionLogicalOperator::create(shared, fields, ProjectionLogicalOperator::Asterisk{false});
    const auto combined = UnionLogicalOperator::create({left, right});
    const LogicalPlan plan{INVALID_QUERY_ID, {SinkLogicalOperator::create(combined, sink->getSinkDescriptor().value())}};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(prepared.makeOptimizer().optimize(plan)), ErrorCode::UnsupportedQuery);
}

TEST_F(DistributedPlanningTest, AsyncDecompositionPrecedesNetworkDecompositionAcrossWorkers)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'sink-node:8080' SET ('sink-node:9090' AS DATA, 20 AS "MAX_OPERATORS");
        CREATE WORKER 'source-node:8080' SET ('source-node:9090' AS DATA, 0 AS "MAX_OPERATORS", 'sink-node:8080' AS "DOWNSTREAM");
        CREATE LOGICAL SOURCE mock_source (a UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR mock_source TYPE File
            SET ('source-node:8080' AS "SOURCE"."HOST", 'does_not_exist' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK mock_sink (result UINT64 NOT NULL) TYPE VOID SET ('sink-node:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        "SELECT ASYNC_DELAY(a, 1) AS result FROM mock_source INTO mock_sink");
    const auto distributed = prepared.optimizeFull();
    ASSERT_EQ(distributed.globalPlan.getRootOperators().size(), 1);
    const auto countAsync = [](const LogicalPlan& plan)
    {
        size_t count = 0;
        for (const auto& root : plan.getRootOperators())
        {
            count += std::ranges::count_if(
                BFSRange(root), [](const LogicalOperator& op) { return op.tryGetAs<AsynchronousOperator>().has_value(); });
        }
        return count;
    };
    EXPECT_EQ(countAsync(distributed.globalPlan), 1);
    const auto channels = extractAsyncChannels(distributed.localPlans.at(Host{"sink-node:8080"}));
    ASSERT_EQ(channels.sources.size(), 1);
    ASSERT_EQ(channels.sinks.size(), 1);
    EXPECT_EQ(channels.sources.front(), channels.sinks.front());

    size_t networkSources = 0;
    size_t networkSinks = 0;
    for (const auto& [host, plans] : distributed.localPlans)
    {
        for (const auto& plan : plans)
        {
            EXPECT_EQ(countAsync(plan), 0);
            for (const auto& source : getOperatorByType<SourceDescriptorLogicalOperator>(plan))
            {
                if (source->getSourceDescriptor().getSourceType() == Identifier::parse("Network"))
                {
                    ++networkSources;
                    EXPECT_EQ(host, Host{"sink-node:8080"});
                }
            }
            for (const auto& sink : getOperatorByType<SinkLogicalOperator>(plan))
            {
                if (sink->getSinkDescriptor()->getSinkType() == "NETWORK")
                {
                    ++networkSinks;
                    EXPECT_EQ(host, Host{"source-node:8080"});
                }
            }
        }
    }
    EXPECT_EQ(networkSources, 1);
    EXPECT_EQ(networkSinks, 1);
}

///NOLINTEND(bugprone-unchecked-optional-access, readability-identifier-length)
}
