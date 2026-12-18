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
#include <filesystem>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <variant>
#include <vector>

#include <fmt/format.h>
#include <gtest/gtest.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <rust/cxx.h>

#include <Config/Config.hpp>
#include <Config/Topology.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Model/Expectation.hpp>
#include <Model/RunnablePartition.hpp>
#include <Model/RunnableTestFile.hpp>
#include <Model/Verdict.hpp>
#include <Parser/SystestParser.hpp>
#include <Parser/TestFileBuilder.hpp>
#include <Rewriter/NamePrefixer.hpp>
#include <Rewriter/RewriteContext.hpp>
#include <Rewriter/TestFilePreparer.hpp>
#include <Runner/Cluster.hpp>
#include <Runner/TestRunner.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SingleWorkerTopology.hpp>
#include <TemporaryDirectory.hpp>

namespace NES
{

class RunnerTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("Runner.log", LogLevel::LOG_DEBUG); }

    /// The mismatch text of a failed test case, and empty text otherwise, so an assertion can print why it failed.
    static std::string getDetail(const ReportEntry& entry)
    {
        const auto* verdict = std::get_if<Verdict>(&entry.outcome);
        return verdict != nullptr and not verdict->has_value() ? verdict->error().detail : std::string{};
    }

    static Cluster createCluster()
    {
        return Cluster{Cluster::Config{
            .mode = Bridge::WorkerMode::Embedded,
            .topology = Testing::singleWorkerTopology(),
            .optimizerConfig = defaultConfiguration<QueryOptimizerConfiguration>(),
            .workerConfig = {}}};
    }

    /// A test file with one source row and one query that reads it, rewritten for the worker of the test cluster.
    static RunnableTestFile rewriteOneTuple(const std::filesystem::path& workingDir, const std::string& name)
    {
        SystestParser parser;
        parser.loadString(
            "CREATE LOGICAL SOURCE oneTuple(field_1 UINT64 NOT NULL);\n"
            "CREATE PHYSICAL SOURCE FOR oneTuple TYPE File;\n"
            "ATTACH INLINE\n"
            "1\n"
            "\n"
            "CREATE SINK sinkOneTuple(field_1 UINT64 NOT NULL) TYPE File;\n"
            "\n"
            "SELECT field_1 FROM oneTuple INTO sinkOneTuple;\n"
            "----\n"
            "1\n");
        const auto [sourceWorker, sinkWorker] = choosePlacement(Testing::singleWorkerTopology());
        const auto testFile = workingDir / (name + ".test");
        return TestFilePreparer::rewritePartition(
            buildTestFile(parser, testFile),
            RewriteContext{
                .testFileKey = TestFileKeyFactory{workingDir}.deriveKeyOf(testFile, 0, 1),
                .name = name,
                .workingDir = workingDir,
                .testDataDir = "/data",
                .sourceWorker = sourceWorker,
                .sinkWorker = sinkWorker});
    }
};

/// The checks come back in test file order whichever query finishes first.
TEST_F(RunnerTest, RunsTwoTestFilesConcurrently)
{
    const Testing::TemporaryDirectory workingDir;
    const auto cluster = createCluster();
    TestRunner runner{
        SystestConfiguration{},
        cluster,
        {RunnablePartition{.overrides = {}, .file = rewriteOneTuple(workingDir.get(), "First")},
         RunnablePartition{.overrides = {}, .file = rewriteOneTuple(workingDir.get(), "Second")}}};
    const auto checked = runner.submitAll(2);

    ASSERT_EQ(checked.size(), 2U);
    EXPECT_EQ(checked.at(0).id.originFile, "First");
    EXPECT_EQ(checked.at(1).id.originFile, "Second");
    EXPECT_TRUE(hasPassed(checked.at(0).outcome)) << getDetail(checked.at(0));
    EXPECT_TRUE(hasPassed(checked.at(1).outcome)) << getDetail(checked.at(1));
}

TEST_F(RunnerTest, StopsQueryPastTimeout)
{
    const auto [sourceWorker, sinkWorker] = choosePlacement(Testing::singleWorkerTopology());
    RunnableTestFile runnable;
    runnable.name = "Endless";
    runnable.setupStatements.emplace_back(
        SetupStatement{.sql = "CREATE LOGICAL SOURCE endless(id UINT64 NOT NULL)", .inlineData = std::nullopt});
    runnable.setupStatements.emplace_back(
        SetupStatement{
            .sql = fmt::format(
                R"(CREATE PHYSICAL SOURCE FOR endless TYPE Generator SET(
                '{}' AS SOURCE.WORKER,
                'NONE' AS GENERATOR_SOURCE.STOP_GENERATOR_WHEN_SEQUENCE_FINISHES,
                1 AS GENERATOR_SOURCE.SEED,
                'FIXED' AS GENERATOR_SOURCE.GENERATOR_RATE_TYPE,
                'emit_rate 10' AS GENERATOR_SOURCE.GENERATOR_RATE_CONFIG,
                'SEQUENCE UINT64 0 10 1' AS GENERATOR_SOURCE.GENERATOR_SCHEMA,
                'CSV' AS INPUT_FORMATTER."TYPE"))",
                sourceWorker.getOriginalString()),
            .inlineData = std::nullopt});
    runnable.testCases.push_back(
        RewrittenTestCase{
            .action = RewrittenQuery{
                .sql = fmt::format(
                    R"(SELECT id FROM endless INTO Void('{}' AS SINK.WORKER, 'NATIVE' AS OUTPUT_FORMATTER."TYPE"))",
                    sinkWorker.getOriginalString()),
                .id = SystestQueryId{1},
                .resultFile = std::nullopt,
                .declaredSinkSchema = std::nullopt,
                .inputFiles = {},
                .expected = ExpectedRows{}}});

    const auto cluster = createCluster();
    SystestConfiguration config;
    config.queryTimeoutSeconds = 1;
    TestRunner runner{config, cluster, {RunnablePartition{.overrides = {}, .file = std::move(runnable)}}};
    ASSERT_TRUE(runner.getRejected().empty()) << getDetail(runner.getRejected().front());
    const auto checked = runner.submitAll(1);

    ASSERT_EQ(checked.size(), 1U);
    ASSERT_TRUE(getDetail(checked.at(0)).contains("timed out")) << getDetail(checked.at(0));

    /// The stop request does not wait, so the query stops a moment after the run returns.
    constexpr std::chrono::milliseconds pollInterval{100};
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{30};
    std::string queries;
    while (not queries.contains("Stopped") and std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(pollInterval);
        queries = std::string{cluster.getCoordinator().submit("SHOW QUERIES", Bridge::WaitMode::None, 0).result};
    }
    EXPECT_TRUE(queries.contains("Stopped")) << queries;
}

TEST_F(RunnerTest, PlacesOnFirstAllowedWorkers)
{
    const auto source = Identifier::parse("SOURCE_NODE");
    const auto sink = Identifier::parse("SINK_NODE");
    ClusterConfiguration topology{
        .workers
        = {TopologyWorker{
               .name = sink,
               .host = "sink-node:8080",
               .dataAddress = "sink-node:9090",
               .maxOperators = std::nullopt,
               .downstream = {},
               .config = {}},
           TopologyWorker{
               .name = source,
               .host = "source-node:8080",
               .dataAddress = "source-node:9090",
               .maxOperators = std::nullopt,
               .downstream = {sink},
               .config = {}}},
        .allowSourcePlacement = {source, sink},
        .allowSinkPlacement = {sink}};

    const auto [sourceWorker, sinkWorker] = choosePlacement(topology);
    EXPECT_EQ(sourceWorker, source);
    EXPECT_EQ(sinkWorker, sink);

    topology.allowSinkPlacement.clear();
    EXPECT_THROW(std::ignore = choosePlacement(topology), Exception);
}

}
