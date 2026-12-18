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

#include <atomic>
#include <barrier>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <gtest/gtest.h>

#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Runtime/Execution/QueryStatus.hpp>
#include <ErrorHandling.hpp>

using namespace std::chrono_literals;

namespace NES
{

class QueryLogTest : public ::testing::Test
{
protected:
    void SetUp() override { queryLog = std::make_unique<QueryLog>(); }

    std::unique_ptr<QueryLog> queryLog;
    const QueryId testQueryId = QueryId{1};
    const std::chrono::system_clock::time_point testTime = std::chrono::system_clock::now();
};

/// NOLINTBEGIN(readability-magic-numbers,bugprone-unchecked-optional-access,misc-include-cleaner)
TEST_F(QueryLogTest, LogQueryStatusChangeBasic)
{
    EXPECT_TRUE(queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime));
    EXPECT_TRUE(queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms));
    EXPECT_TRUE(queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 200ms));
}

TEST_F(QueryLogTest, GetLogForQuery)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 200ms);

    const auto log = queryLog->getLogForQuery(testQueryId);
    ASSERT_TRUE(log.has_value());
    EXPECT_EQ(log->size(), 3);

    EXPECT_EQ(log->at(0).state, QueryStatus::Started);
    EXPECT_EQ(log->at(1).state, QueryStatus::Running);
    EXPECT_EQ(log->at(2).state, QueryStatus::Stopped);
}

TEST_F(QueryLogTest, GetLogForNonExistentQuery)
{
    const auto log = queryLog->getLogForQuery(QueryId{1});
    EXPECT_FALSE(log.has_value());
}

TEST_F(QueryLogTest, RegisterQueryOnlyOnce)
{
    EXPECT_TRUE(queryLog->registerQuery(testQueryId, testTime));
    EXPECT_FALSE(queryLog->registerQuery(testQueryId, testTime + 100ms));

    const auto log = queryLog->getLogForQuery(testQueryId);
    ASSERT_TRUE(log.has_value());
    ASSERT_EQ(log->size(), 1);
    EXPECT_EQ(log->at(0).state, QueryStatus::Registered);
    EXPECT_EQ(log->at(0).timestamp, testTime);
}

TEST_F(QueryLogTest, RegisterQueryRejectsQueryWithEntries)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 100ms);

    EXPECT_FALSE(queryLog->registerQuery(testQueryId, testTime + 200ms));
    EXPECT_EQ(queryLog->getLogForQuery(testQueryId)->size(), 2);
}

TEST_F(QueryLogTest, RemoveQueryAllowsRegisteringAgain)
{
    ASSERT_TRUE(queryLog->registerQuery(testQueryId, testTime));
    queryLog->removeQuery(testQueryId);

    EXPECT_FALSE(queryLog->getQueryStatus(testQueryId).has_value());
    EXPECT_TRUE(queryLog->registerQuery(testQueryId, testTime + 100ms));
}

TEST_F(QueryLogTest, ConcurrentRegisterQueryAcceptsOne)
{
    constexpr uint64_t numThreads = 8;
    std::atomic<uint64_t> accepted{0};
    {
        std::barrier startBarrier{numThreads};
        std::vector<std::jthread> threads;
        threads.reserve(numThreads);
        for (uint64_t threadId = 0; threadId < numThreads; ++threadId)
        {
            threads.emplace_back(
                [&]
                {
                    startBarrier.arrive_and_wait();
                    if (queryLog->registerQuery(testQueryId, std::chrono::system_clock::now()))
                    {
                        ++accepted;
                    }
                });
        }
    }

    EXPECT_EQ(accepted.load(), 1);
    EXPECT_EQ(queryLog->getLogForQuery(testQueryId)->size(), 1);
}

TEST_F(QueryLogTest, GetQuerySummarySuccessfulExecution)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 200ms);

    const auto status = queryLog->getQueryStatus(testQueryId);
    ASSERT_TRUE(status.has_value());

    EXPECT_EQ(status->queryId, testQueryId);
    EXPECT_EQ(status->state, QueryStatus::Stopped);

    EXPECT_TRUE(status->metrics.start.has_value());
    EXPECT_TRUE(status->metrics.running.has_value());
    EXPECT_TRUE(status->metrics.stop.has_value());
    EXPECT_FALSE(status->metrics.error.has_value());

    EXPECT_EQ(*status->metrics.start, testTime);
    EXPECT_EQ(*status->metrics.running, testTime + 100ms);
    EXPECT_EQ(*status->metrics.stop, testTime + 200ms);
}

TEST_F(QueryLogTest, GetQuerySummaryWithFailure)
{
    const Exception testError{"Test error", 500};

    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryFailure(testQueryId, testError, testTime + 200ms);

    auto summary = queryLog->getQueryStatus(testQueryId);
    ASSERT_TRUE(summary.has_value());

    EXPECT_EQ(summary->queryId, testQueryId);
    EXPECT_EQ(summary->state, QueryStatus::Failed);

    EXPECT_TRUE(summary->metrics.start.has_value());
    EXPECT_TRUE(summary->metrics.running.has_value());
    EXPECT_TRUE(summary->metrics.stop.has_value());
    EXPECT_TRUE(summary->metrics.error.has_value());

    EXPECT_EQ(summary->metrics.error->code(), 500);
    EXPECT_EQ(summary->metrics.error->what(), "Test error");
}

TEST_F(QueryLogTest, GetQuerySummaryPartialExecution)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);

    const auto status = queryLog->getQueryStatus(testQueryId);
    ASSERT_TRUE(status.has_value());

    EXPECT_EQ(status->queryId, testQueryId);
    EXPECT_EQ(status->state, QueryStatus::Running);

    EXPECT_TRUE(status->metrics.start.has_value());
    EXPECT_TRUE(status->metrics.running.has_value());
    EXPECT_FALSE(status->metrics.stop.has_value());
    EXPECT_FALSE(status->metrics.error.has_value());
}

TEST_F(QueryLogTest, GetQuerySummaryForNonExistentQuery)
{
    const auto status = queryLog->getQueryStatus(QueryId{1});
    EXPECT_FALSE(status.has_value());
}

TEST_F(QueryLogTest, MultipleQueriesIndependentLogs)
{
    const auto query1 = QueryId{1};
    const auto query2 = QueryId{2};

    queryLog->logQueryStatusChange(query1, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(query2, QueryStatus::Started, testTime + 50ms);
    queryLog->logQueryStatusChange(query1, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryFailure(query2, Exception{"Query 2 failed", 400}, testTime + 150ms); /// NOLINT(*-magic-numbers)

    const auto status1 = queryLog->getQueryStatus(query1);
    const auto status2 = queryLog->getQueryStatus(query2);

    ASSERT_TRUE(status1.has_value());
    ASSERT_TRUE(status2.has_value());

    EXPECT_EQ(status1->state, QueryStatus::Running);
    EXPECT_EQ(status2->state, QueryStatus::Failed);

    EXPECT_FALSE(status1->metrics.error.has_value());
    EXPECT_TRUE(status2->metrics.error.has_value());
    EXPECT_EQ(status2->metrics.error->code(), 400);
}

TEST_F(QueryLogTest, QueryStatusChangeConstructors)
{
    /// Test state-only constructor
    const QueryStatusChange stateChange1(QueryStatus::Running, testTime);
    EXPECT_EQ(stateChange1.state, QueryStatus::Running);
    EXPECT_EQ(stateChange1.timestamp, testTime);
    EXPECT_FALSE(stateChange1.exception.has_value());

    /// Test exception constructor
    const Exception testError{"Test exception", 404};
    QueryStatusChange stateChange2(testError, testTime);
    EXPECT_EQ(stateChange2.state, QueryStatus::Failed);
    EXPECT_EQ(stateChange2.timestamp, testTime);
    EXPECT_TRUE(stateChange2.exception.has_value());
    EXPECT_EQ(stateChange2.exception->code(), 404);
}

TEST_F(QueryLogTest, OutOfOrderEventsWithMonotonicTimestamps)
{
    /// Test that events can arrive out of order but with monotonic timestamps
    /// Events arrive in order: Running, Started, Stopped (out of logical order)
    /// But timestamps are monotonic: t0 <= t1 <= t2
    const auto time0 = testTime;
    const auto time1 = testTime + 100ms;
    const auto time2 = testTime + 200ms;

    /// Log events out of logical order but with monotonic timestamps
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, time1);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, time0);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, time2);

    /// Verify that the log preserves the order events were logged
    const auto log = queryLog->getLogForQuery(testQueryId);
    ASSERT_TRUE(log.has_value());
    EXPECT_EQ(log->size(), 3);

    /// Verify status uses the most recent state and appropriate timestamps
    const auto status = queryLog->getQueryStatus(testQueryId);
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status->state, QueryStatus::Stopped);

    /// Metrics should reflect the actual timestamps, not arrival order
    EXPECT_TRUE(status->metrics.start.has_value());
    EXPECT_TRUE(status->metrics.running.has_value());
    EXPECT_TRUE(status->metrics.stop.has_value());

    EXPECT_EQ(*status->metrics.start, time0);
    EXPECT_EQ(*status->metrics.running, time1);
    EXPECT_EQ(*status->metrics.stop, time2);
}

TEST_F(QueryLogTest, EventsWithEqualTimestamps)
{
    /// Test behavior when multiple events have the same timestamp
    const auto sameTime = testTime;
    const Exception testError{"Test failure", 500};

    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Registered, sameTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, sameTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, sameTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, sameTime);
    queryLog->logQueryFailure(testQueryId, testError, sameTime);

    const auto log = queryLog->getLogForQuery(testQueryId);
    ASSERT_TRUE(log.has_value());
    EXPECT_EQ(log->size(), 5);

    /// All events should have the same timestamp
    for (const auto& entry : *log)
    {
        EXPECT_EQ(entry.timestamp, sameTime);
    }

    /// Status should show the final state (Failed)
    const auto status = queryLog->getQueryStatus(testQueryId);
    ASSERT_TRUE(status.has_value());
    EXPECT_EQ(status->state, QueryStatus::Failed);

    /// All metric timestamps should be the same
    EXPECT_EQ(*status->metrics.start, sameTime);
    EXPECT_EQ(*status->metrics.running, sameTime);
    EXPECT_EQ(*status->metrics.stop, sameTime);

    /// Error should be captured
    EXPECT_TRUE(status->metrics.error.has_value());
    EXPECT_EQ(status->metrics.error->code(), 500);
    EXPECT_STREQ(status->metrics.error->what(), "Test failure");
}

TEST_F(QueryLogTest, MultiThreadedLogging)
{
    /// Test that multiple threads can safely log to the same QueryLog instance
    constexpr uint64_t numThreads = 16;
    constexpr uint64_t numQueries = 1'000;
    const auto baseTime = testTime;

    /// Pre-generate all query IDs
    std::vector<QueryId> queryIds;
    queryIds.reserve(numQueries);
    for (uint64_t i = 0; i < numQueries; ++i)
    {
        queryIds.emplace_back(static_cast<int64_t>(i + 1));
    }

    std::barrier barrier{numThreads};

    const auto logSubmission = [this, baseTime, &barrier, &queryIds]
    {
        barrier.arrive_and_wait();
        /// Each thread logs the same sequence of state changes for all queries
        for (uint64_t i = 0; i < numQueries; ++i)
        {
            const auto timestamp = baseTime + std::chrono::milliseconds{i * 10};

            queryLog->logQueryStatusChange(queryIds[i], QueryStatus::Registered, timestamp);
            queryLog->logQueryStatusChange(queryIds[i], QueryStatus::Started, timestamp);
            queryLog->logQueryStatusChange(queryIds[i], QueryStatus::Running, timestamp);
            queryLog->logQueryStatusChange(queryIds[i], QueryStatus::Stopped, timestamp);
            queryLog->logQueryFailure(queryIds[i], Exception{"Test failure", 404}, timestamp);
            queryLog->logQueryStatusChange(queryIds[i], QueryStatus::Running, timestamp);
        }
    };

    {
        std::vector<std::jthread> threads;
        threads.reserve(numThreads);
        /// Launch multiple threads that log events for different queries
        for (uint64_t threadId = 0; threadId < numThreads; ++threadId)
        {
            threads.emplace_back(logSubmission);
        }
    }

    /// Verify that each query's events were logged correctly
    constexpr uint64_t eventsPerQuery = numThreads * 6;
    for (uint64_t i = 0; i < numQueries; ++i)
    {
        const auto log = queryLog->getLogForQuery(queryIds[i]);
        ASSERT_TRUE(log.has_value()) << "Query " << i << " events not found";
        EXPECT_EQ(log->size(), eventsPerQuery) << "Query " << i << " wrong event count";

        const auto status = queryLog->getQueryStatus(queryIds[i]);
        ASSERT_TRUE(status.has_value());
        EXPECT_TRUE(status->metrics.start.has_value());
        EXPECT_TRUE(status->metrics.stop.has_value());
        EXPECT_TRUE(status->metrics.error.has_value());
        EXPECT_EQ(status->metrics.error->code(), 404);
        EXPECT_STREQ(status->metrics.error->what(), "Test failure");
    }

    /// Verify that we have logs for all expected queries and no extra ones
    const auto statusResults = queryLog->getStatus();
    EXPECT_EQ(statusResults.size(), numQueries);
}

/// A change at `after` is in the window, a change at `until` is not.
TEST_F(QueryLogTest, ChangesBetweenIncludesAfterAndExcludesUntil)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 200ms);

    const auto changes = queryLog->getQueryChangesBetween(testTime + 100ms, testTime + 200ms);
    ASSERT_EQ(changes.size(), 1);
    ASSERT_EQ(changes.at(testQueryId).size(), 1);
    EXPECT_EQ(changes.at(testQueryId).at(0).state, QueryStatus::Running);
}

/// Each window starts at the `until` of the previous one, like consecutive heartbeats,
/// so every change is in exactly one window and none is lost or repeated.
TEST_F(QueryLogTest, ChangesBetweenConsecutiveWindowsListEachChangeOnce)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Stopped, testTime + 200ms);

    const auto first = queryLog->getQueryChangesBetween(testTime, testTime + 100ms).at(testQueryId);
    const auto second = queryLog->getQueryChangesBetween(testTime + 100ms, testTime + 300ms).at(testQueryId);
    ASSERT_EQ(first.size(), 1);
    ASSERT_EQ(second.size(), 2);
    EXPECT_EQ(first.at(0).state, QueryStatus::Started);
    EXPECT_EQ(second.at(0).state, QueryStatus::Running);
    EXPECT_EQ(second.at(1).state, QueryStatus::Stopped);
}

/// The changes are grouped by query, each query's changes stay sorted by time, and a failure keeps its error.
TEST_F(QueryLogTest, ChangesBetweenGroupsChangesByQuery)
{
    const QueryId otherQueryId{2};
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(otherQueryId, QueryStatus::Started, testTime + 50ms);
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Running, testTime + 100ms);
    queryLog->logQueryFailure(otherQueryId, Exception{"Test error", 500}, testTime + 150ms);

    const auto changes = queryLog->getQueryChangesBetween(testTime, testTime + 200ms);
    ASSERT_EQ(changes.size(), 2);

    const auto& testQueryChanges = changes.at(testQueryId);
    ASSERT_EQ(testQueryChanges.size(), 2);
    EXPECT_EQ(testQueryChanges.at(0).state, QueryStatus::Started);
    EXPECT_EQ(testQueryChanges.at(1).state, QueryStatus::Running);

    const auto& otherQueryChanges = changes.at(otherQueryId);
    ASSERT_EQ(otherQueryChanges.size(), 2);
    EXPECT_EQ(otherQueryChanges.at(0).state, QueryStatus::Started);
    EXPECT_EQ(otherQueryChanges.at(1).state, QueryStatus::Failed);
    ASSERT_TRUE(otherQueryChanges.at(1).exception.has_value());
    EXPECT_EQ(otherQueryChanges.at(1).exception->code(), 500);
}

/// A query whose changes all lie outside the window is not listed.
TEST_F(QueryLogTest, ChangesBetweenLeavesOutQueriesWithoutChangesInWindow)
{
    const QueryId otherQueryId{2};
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);
    queryLog->logQueryStatusChange(otherQueryId, QueryStatus::Started, testTime + 150ms);

    const auto changes = queryLog->getQueryChangesBetween(testTime + 100ms, testTime + 200ms);
    ASSERT_EQ(changes.size(), 1);
    EXPECT_TRUE(changes.contains(otherQueryId));
}

/// A window without changes is empty, as in a heartbeat where no query changed its state.
TEST_F(QueryLogTest, ChangesBetweenIsEmptyWithoutChangesInWindow)
{
    queryLog->logQueryStatusChange(testQueryId, QueryStatus::Started, testTime);

    EXPECT_TRUE(queryLog->getQueryChangesBetween(testTime + 100ms, testTime + 200ms).empty());
}

/// NOLINTEND(readability-magic-numbers,bugprone-unchecked-optional-access,misc-include-cleaner)
}
