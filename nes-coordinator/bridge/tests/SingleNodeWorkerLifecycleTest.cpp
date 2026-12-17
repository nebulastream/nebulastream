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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Plans/LogicalPlan.hpp>
#include <SQLQueryParser/AntlrSQLQueryParser.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <nes-coordinator-bridge/planner.h>
#include <nes-coordinator-bridge/test_context.h>
#include <rust/cxx.h>
#include <BaseUnitTest.hpp>
#include <CatalogBridge.hpp>
#include <ErrorHandling.hpp>
#include <PlannerBridge.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <SqlPlanner.hpp>

namespace NES
{
namespace
{
constexpr std::string_view WorkerHost = "localhost:8080";
/// The smallest buffer size the configuration accepts.
constexpr size_t OperatorBufferSize = 256;
/// Wider than one operator buffer, so the compiler rejects a pipeline that scans this schema.
constexpr size_t WideColumnCount = (OperatorBufferSize / sizeof(uint64_t)) + 1;
/// Keeps the buffer pool of each test's worker small.
constexpr size_t TotalMemoryInBytes = 64UZ * 1024 * 1024;

std::string columns(const size_t count)
{
    std::string result;
    for (size_t i = 0; i < count; ++i)
    {
        result += fmt::format("{}c{} UINT64 NOT NULL", i == 0 ? "" : ", ", i);
    }
    return result;
}

/// The catalog holds a narrow source that compiles and a wide source that fails compilation, both read from /dev/null.
std::string catalogSql()
{
    std::string sql = fmt::format(R"(CREATE WORKER '{}' SET ('localhost:9090' AS DATA, 10 AS "MAX_OPERATORS");)", WorkerHost);
    for (const auto& [name, count] :
         {std::pair{std::string_view{"narrow"}, size_t{2}}, std::pair{std::string_view{"wide"}, WideColumnCount}})
    {
        sql += fmt::format(
            R"(
            CREATE LOGICAL SOURCE {0}_source ({1});
            CREATE PHYSICAL SOURCE FOR {0}_source TYPE File
                SET ('{2}' AS "SOURCE"."HOST", '/dev/null' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE");
            CREATE SINK {0}_sink ({1}) TYPE VOID SET ('{2}' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
            )",
            name,
            columns(count),
            WorkerHost);
    }
    return sql;
}

/// Plans `SELECT * FROM <name>_source INTO <name>_sink` and returns the worker's only fragment with the given query id.
LogicalPlan planFor(const std::string_view name, const QueryId queryId)
{
    const auto context = Bridge::create_test_planner_context();
    const Bridge::PlannerBridge planner{.config = defaultConfiguration<QueryOptimizerConfiguration>(), .mode = Bridge::WorkerMode::Remote};
    for (const auto& statement : unwrapOrThrow(AntlrSQLQueryParser::splitStatements(catalogSql())))
    {
        context->execute_setup_statement(planner.plan(context->context(), statement).statement_json);
    }

    auto fragments
        = SqlPlanner{std::make_shared<CatalogBridge>(context->context()), defaultConfiguration<QueryOptimizerConfiguration>(), std::nullopt}
              .plan(fmt::format("SELECT * FROM {0}_source INTO {0}_sink", name))
              .fragments;
    if (fragments.size() != 1 || fragments.front().host != Host{std::string{WorkerHost}})
    {
        throw TestException("expected exactly one fragment on {}", WorkerHost);
    }
    auto plan = std::move(fragments.front().plan);
    plan.setQueryId(queryId);
    return plan;
}

/// Every test destroys its worker at the end, and the worker's destructor aborts if a query leaked a buffer.
class SingleNodeWorkerLifecycleTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("SingleNodeWorkerLifecycleTest.log", LogLevel::LOG_DEBUG); }

protected:
    static SingleNodeWorkerConfiguration configuration()
    {
        auto config = defaultConfiguration<SingleNodeWorkerConfiguration>();
        config.workerConfiguration.defaultQueryExecution.operatorBufferSize = OperatorBufferSize;
        config.workerConfiguration.totalMemoryInBytes = TotalMemoryInBytes;
        return config;
    }

    SingleNodeWorker worker{configuration(), Host{std::string{WorkerHost}}};
};
}

TEST_F(SingleNodeWorkerLifecycleTest, RejectsInvalidQueryId)
{
    const auto started = worker.startQuery(planFor("narrow", INVALID_QUERY_ID));

    ASSERT_FALSE(started.has_value());
    EXPECT_EQ(started.error().code(), ErrorCode::QueryInvalid);
}

TEST_F(SingleNodeWorkerLifecycleTest, RejectsSecondStartOfSameQuery)
{
    const QueryId queryId{1};
    ASSERT_EQ(worker.startQuery(planFor("narrow", queryId)), queryId);

    const auto repeated = worker.startQuery(planFor("narrow", queryId));

    ASSERT_FALSE(repeated.has_value());
    EXPECT_EQ(repeated.error().code(), ErrorCode::QueryAlreadyRegistered);
    EXPECT_TRUE(worker.getQueryStatus(queryId).has_value()) << "the rejected repeat must not remove the running query";
}

TEST_F(SingleNodeWorkerLifecycleTest, FailedStartReleasesQueryId)
{
    const QueryId queryId{2};

    const auto failed = worker.startQuery(planFor("wide", queryId));

    ASSERT_FALSE(failed.has_value());
    EXPECT_EQ(failed.error().code(), ErrorCode::TuplesTooLargeForPipelineBufferSize);
    const auto status = worker.getQueryStatus(queryId);
    ASSERT_FALSE(status.has_value()) << "a query that failed to start must leave no entry in the query log";
    EXPECT_EQ(status.error().code(), ErrorCode::QueryNotFound);

    EXPECT_EQ(worker.startQuery(planFor("narrow", queryId)), queryId) << "a retry after a failed start must be accepted";
}

}
