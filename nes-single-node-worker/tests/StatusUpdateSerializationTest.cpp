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
#include <optional>
#include <vector>

#include <gtest/gtest.h>

#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <ErrorHandling.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerRPCService.pb.h>
#include <StatusUpdateSerialization.hpp>

using namespace std::chrono_literals;

namespace NES
{

class StatusUpdateSerializationTest : public ::testing::Test
{
protected:
    /// A whole number of milliseconds, so that a timestamp survives the conversion to milliseconds unchanged.
    const std::chrono::system_clock::time_point testTime{std::chrono::milliseconds{1'700'000'000'000}};
    const QueryId testQueryId = QueryId{1};
    const QueryId otherQueryId = QueryId{2};

    static uint64_t toMillis(const std::chrono::system_clock::time_point timePoint)
    {
        return std::chrono::duration_cast<std::chrono::milliseconds>(timePoint.time_since_epoch()).count();
    }
};

/// NOLINTBEGIN(readability-magic-numbers,bugprone-unchecked-optional-access,misc-include-cleaner)

/// A heartbeat carries its window and the changes of every query, with the error of a failure.
TEST_F(StatusUpdateSerializationTest, HeartbeatListsChanges)
{
    const QueryLog::QueryStatusLog changes{
        {testQueryId, {QueryStatusChange{QueryStatus::Running, testTime + 100ms}}},
        {otherQueryId, {QueryStatusChange{Exception{"Test error", 500}, testTime + 200ms}}}};

    const auto update = serializeHeartbeat(testTime, testTime + 1s, changes);

    ASSERT_EQ(update.update_case(), WorkerStatusUpdate::kHeartbeat);
    EXPECT_EQ(update.until_unix_timestamp_in_milli_seconds(), toMillis(testTime + 1s));
    EXPECT_EQ(update.heartbeat().after_unix_timestamp_in_milli_seconds(), toMillis(testTime));
    ASSERT_EQ(update.heartbeat().queries_size(), 2);

    /// The map has no order, so the two queries can come in either order.
    const bool testQueryFirst = QueryPlanSerializationUtil::deserializeQueryId(update.heartbeat().queries(0).query_id()) == testQueryId;
    const auto& testQuery = update.heartbeat().queries(testQueryFirst ? 0 : 1);
    const auto& otherQuery = update.heartbeat().queries(testQueryFirst ? 1 : 0);
    EXPECT_EQ(QueryPlanSerializationUtil::deserializeQueryId(testQuery.query_id()), testQueryId);
    EXPECT_EQ(QueryPlanSerializationUtil::deserializeQueryId(otherQuery.query_id()), otherQueryId);
    ASSERT_EQ(testQuery.changes_size(), 1);
    ASSERT_EQ(otherQuery.changes_size(), 1);

    const auto& running = testQuery.changes(0);
    EXPECT_EQ(running.state(), ::QueryState::Running);
    EXPECT_EQ(running.unix_timestamp_in_milli_seconds(), toMillis(testTime + 100ms));
    EXPECT_FALSE(running.has_error());

    const auto& failed = otherQuery.changes(0);
    EXPECT_EQ(failed.state(), ::QueryState::Failed);
    ASSERT_TRUE(failed.has_error());
    EXPECT_EQ(failed.error().code(), 500);
    EXPECT_EQ(failed.error().message(), "Test error");
}

/// The changes of one query keep their order in the heartbeat.
TEST_F(StatusUpdateSerializationTest, HeartbeatKeepsOrderOfChangesOfAQuery)
{
    const QueryLog::QueryStatusLog changes{
        {testQueryId,
         {QueryStatusChange{QueryStatus::Started, testTime + 100ms}, QueryStatusChange{QueryStatus::Running, testTime + 200ms}}}};

    const auto update = serializeHeartbeat(testTime, testTime + 1s, changes);

    ASSERT_EQ(update.heartbeat().queries_size(), 1);
    const auto& query = update.heartbeat().queries(0);
    ASSERT_EQ(query.changes_size(), 2);
    EXPECT_EQ(query.changes(0).state(), ::QueryState::Started);
    EXPECT_EQ(query.changes(1).state(), ::QueryState::Running);
}

/// A heartbeat without changes is still a heartbeat, so the coordinator sees that the worker is alive.
TEST_F(StatusUpdateSerializationTest, HeartbeatWithoutChangesIsAHeartbeat)
{
    const auto update = serializeHeartbeat(testTime, testTime + 1s, {});

    EXPECT_EQ(update.update_case(), WorkerStatusUpdate::kHeartbeat);
    EXPECT_EQ(update.heartbeat().queries_size(), 0);
}

/// A full state lists every query with its state, and only the timestamps that the query has.
TEST_F(StatusUpdateSerializationTest, FullStateListsEveryQuery)
{
    const std::vector<LocalQueryStatusSnapshot> queries{
        {.queryId = testQueryId,
         .state = QueryStatus::Running,
         .metrics = {.start = testTime, .running = testTime + 100ms, .stop = std::nullopt, .error = std::nullopt}},
        {.queryId = otherQueryId,
         .state = QueryStatus::Failed,
         .metrics = {.start = testTime, .running = std::nullopt, .stop = testTime + 200ms, .error = Exception{"Test error", 500}}}};

    const auto update = serializeFullState(testTime + 1s, queries);

    ASSERT_EQ(update.update_case(), WorkerStatusUpdate::kFullState);
    EXPECT_EQ(update.until_unix_timestamp_in_milli_seconds(), toMillis(testTime + 1s));
    ASSERT_EQ(update.full_state().queries_size(), 2);

    const auto& running = update.full_state().queries(0);
    EXPECT_EQ(QueryPlanSerializationUtil::deserializeQueryId(running.query_id()), testQueryId);
    EXPECT_EQ(running.state(), ::QueryState::Running);
    EXPECT_EQ(running.metrics().startunixtimeinms(), toMillis(testTime));
    EXPECT_EQ(running.metrics().runningunixtimeinms(), toMillis(testTime + 100ms));
    EXPECT_FALSE(running.metrics().has_stopunixtimeinms());
    EXPECT_FALSE(running.metrics().has_error());

    const auto& failed = update.full_state().queries(1);
    EXPECT_EQ(QueryPlanSerializationUtil::deserializeQueryId(failed.query_id()), otherQueryId);
    EXPECT_EQ(failed.state(), ::QueryState::Failed);
    EXPECT_FALSE(failed.metrics().has_runningunixtimeinms());
    EXPECT_EQ(failed.metrics().stopunixtimeinms(), toMillis(testTime + 200ms));
    ASSERT_TRUE(failed.metrics().has_error());
    EXPECT_EQ(failed.metrics().error().code(), 500);
}

/// A worker without queries sends an empty full state, which tells the coordinator that no query runs there.
TEST_F(StatusUpdateSerializationTest, FullStateWithoutQueriesIsAFullState)
{
    const auto update = serializeFullState(testTime, {});

    EXPECT_EQ(update.update_case(), WorkerStatusUpdate::kFullState);
    EXPECT_EQ(update.full_state().queries_size(), 0);
}

/// NOLINTEND(readability-magic-numbers,bugprone-unchecked-optional-access,misc-include-cleaner)
}
