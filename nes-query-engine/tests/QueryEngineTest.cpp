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
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdio>
#include <cstdlib>
#include <iterator>
#include <limits>
#include <memory>
#include <mutex>
#include <ostream>
#include <ranges>
#include <semaphore>
#include <thread>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/Ranges.hpp>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <ExecutableQueryPlan.hpp>
#include <PipelineExecutionContext.hpp>
#include <QueryEngineStatisticListener.hpp>
#include <QueryEngineTestingInfrastructure.hpp>
#include <QueryStatus.hpp>
#include <StopRequestType.hpp>
#include <TestSource.hpp>

namespace NES::Testing
{
class QueryEngineTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("QueryEngineTest.log", LogLevel::LOG_DEBUG);
        NES_DEBUG("Setup QueryEngineTest test class.");
    }

    /// A deadlocked engine never returns, so abort after a deadline. The core dump or recorder snapshot then shows the stuck threads.
    void SetUp() override
    {
        BaseUnitTest::SetUp();
        watchdog = std::thread(
            [this]
            {
                std::unique_lock lock(watchdogMutex);
                if (!watchdogCondition.wait_for(lock, WATCHDOG_TIMEOUT, [this] { return testFinished; }))
                {
                    NES_ERROR(
                        "Watchdog: {} timed out after {}, aborting",
                        ::testing::UnitTest::GetInstance()->current_test_info()->name(),
                        WATCHDOG_TIMEOUT);
                    std::abort();
                }
            });
    }

    void TearDown() override
    {
        {
            const std::scoped_lock lock(watchdogMutex);
            testFinished = true;
        }
        watchdogCondition.notify_all();
        watchdog.join();
        BaseUnitTest::TearDown();
    }

private:
    static constexpr std::chrono::seconds WATCHDOG_TIMEOUT{60};
    std::thread watchdog;
    std::mutex watchdogMutex;
    std::condition_variable watchdogCondition;
    bool testFinished = false;
};

TEST_F(QueryEngineTest, simpleTest)
{
    TestingHarness test;
    test.start();
    test.stop();
}

/// The Query consists of just a source without any successor pipelines
TEST_F(QueryEngineTest, singleQueryWithShutdown)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addSink({source});
    auto query = test.addNewQuery(std::move(builder));
    auto queryId = query->queryId;
    auto ctrl = test.sourceControls[source];

    /// Statistics. Note: No Pipeline Terminate and no QueryStop because engine shutdown does not gracefully terminate any query.
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::PipelineStart(1),
        ExpectStats::TaskExecutionStart(4),
        ExpectStats::TaskExecutionComplete(4));

    test.expectQueryStatusEvents(queryId, {QueryStatus::Started, QueryStatus::Running});

    test.start();
    {
        test.startQuery(std::move(query));

        ASSERT_TRUE(ctrl->waitUntilOpened());

        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(test.sinkControls[pipeline]->waitForNumberOfReceivedBuffersOrMore(4));

        /// The tests asserts that a query reaches the running state, to prevent flakey tests. Even if the query already produced 4 buffers
        /// shutting down the engine races the shutdown of the query and the is running report.
        ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();

    ASSERT_TRUE(ctrl->waitUntilDestroyed());
    EXPECT_TRUE(ctrl->wasOpened());
    EXPECT_TRUE(ctrl->wasClosed());
}

/// The Query is stopped via shutdown of the system
TEST_F(QueryEngineTest, singleQueryWithSystemShutdown)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source})});
    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;

    auto ctrl = test.sourceControls[source];
    auto sinkCtrl = test.sinkControls[sink];

    /// Statistics. Note: No Pipeline Terminate and no QueryStop because engine shutdown does not gracefully terminate any query.
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::PipelineStart(2),
        ExpectStats::TaskExecutionStart(8),
        ExpectStats::TaskExecutionComplete(8),
        ExpectStats::TaskEmit(4));

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running});

    test.start();
    {
        test.startQuery(std::move(query));

        ASSERT_TRUE(ctrl->waitUntilOpened());
        ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
        EXPECT_FALSE(ctrl->wasClosed());

        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        /// Worker threads may reorder buffers, so wait for the identifiable buffer before injecting more. The sink order is then fixed.
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(1));
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);

        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(4));
    }

    auto buffers = sinkCtrl->takeBuffers();
    EXPECT_TRUE(verifyIdentifier(buffers[0], 1));
    test.stop();

    ASSERT_TRUE(ctrl->waitUntilDestroyed());
    EXPECT_TRUE(ctrl->wasOpened());
    EXPECT_TRUE(ctrl->wasClosed());
}

/// Source stop: The Query was stopped by the source
TEST_F(QueryEngineTest, singleQueryWithExternalStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source})});
    auto query = test.addNewQuery(std::move(builder));

    auto ctrl = test.sourceControls[source];
    auto sinkCtrl = test.sinkControls[sink];

    /// Statistics. Note: Pipelines are terminated because the query is gracefully stopped. The QueryTermination event is only emitted when
    /// query termination is requested via a system event, not via a source event.
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::QueryStopRequest(0),
        ExpectStats::PipelineStart(2),
        ExpectStats::PipelineStop(2),
        ExpectStats::TaskExecutionStart(10), /// (4 data buffers + EoS watermark buffer) * (P1 + Sink)
        ExpectStats::TaskExecutionComplete(10),
        ExpectStats::TaskEmit(5));

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        ASSERT_TRUE(ctrl->waitUntilOpened());

        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(1));
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectEoS();

        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(4));
    }
    ASSERT_TRUE(sinkCtrl->waitForStop());
    ASSERT_TRUE(ctrl->waitUntilDestroyed());
    EXPECT_TRUE(ctrl->wasOpened());
    EXPECT_TRUE(ctrl->wasClosed());
    ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    test.stop();

    auto buffers = sinkCtrl->takeBuffers();
    EXPECT_EQ(buffers.size(), 5); /// 4 data buffers + EoS watermark buffer
    EXPECT_TRUE(verifyIdentifier(buffers[0], 1));
}

/// System Stop: Meaning the Query was stopped internally from the query manager via the stop query
TEST_F(QueryEngineTest, singleQueryWithSystemStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source})});
    auto query = test.addNewQuery(std::move(builder));

    auto ctrl = test.sourceControls[source];
    auto sinkCtrl = test.sinkControls[sink];
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    /// Statistics.
    ///     Note: Pipelines are terminated because the query is gracefully stopped.
    ///           We expect a range of executed tasks between 8-10 because the query stop races with the 2nd-5th emit.
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::QueryStopRequest(1),
        ExpectStats::PipelineStart(2),
        ExpectStats::PipelineStop(2),
        ExpectStats::TaskExecutionStart(2, 10),
        ExpectStats::TaskExecutionComplete(2, 10),
        ExpectStats::TaskEmit(1, 5));

    test.start();
    {
        test.startQuery(std::move(query));
        /// Source activity can precede the Running notification. Wait before triggering termination.
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        ASSERT_TRUE(ctrl->waitUntilOpened());
        EXPECT_FALSE(ctrl->wasClosed());

        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(1));
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);

        /// Race between Source Data and System Stop
        test.stopQuery(test.queryId(0));
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();

    ASSERT_TRUE(sinkCtrl->waitForStop());
    ASSERT_TRUE(ctrl->waitUntilDestroyed());
    EXPECT_TRUE(ctrl->wasOpened());
    EXPECT_TRUE(ctrl->wasClosed());

    auto buffers = sinkCtrl->takeBuffers();
    EXPECT_GE(buffers.size(), 1) << "Expected at least one buffer";
    EXPECT_TRUE(verifyIdentifier(buffers[0], 1));
}

TEST_F(QueryEngineTest, singleQueryWithSourceFailure)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source})});
    auto query = test.addNewQuery(std::move(builder));

    auto ctrl = test.sourceControls[source];
    auto sinkCtrl = test.sinkControls[sink];
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Failure);

    test.start();
    {
        test.startQuery(std::move(query));
        /// Source activity can precede the Running notification. Wait before triggering termination.
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        ASSERT_TRUE(ctrl->waitUntilOpened());
        EXPECT_FALSE(ctrl->waitUntilClosed());

        ctrl->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(1));
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);

        ctrl->injectError("Source Failed");
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();

    ASSERT_TRUE(ctrl->waitUntilDestroyed());
    EXPECT_TRUE(ctrl->wasOpened());
    EXPECT_TRUE(ctrl->wasClosed());

    auto buffers = sinkCtrl->takeBuffers();
    EXPECT_GE(buffers.size(), 1) << "Expected at least one buffer";
    EXPECT_TRUE(verifyIdentifier(buffers[0], 1));
}

/// Shutdown of the Query Engine will `HardStop` all query plans.
TEST_F(QueryEngineTest, singleQueryWithTwoSourcesShutdown)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source1 = builder.addSource();
    auto source2 = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source1, source2})});
    auto query = test.addNewQuery(std::move(builder));

    auto ctrl1 = test.sourceControls[source1];
    auto ctrl2 = test.sourceControls[source2];
    auto sinkCtrl = test.sinkControls[sink];
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running});

    /// Statistics.
    ///     Note: Pipelines are not terminated, due to system shutdown

    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(0),
        ExpectStats::PipelineStart(2),
        ExpectStats::PipelineStop(0),
        ExpectStats::TaskExecutionStart(8),
        ExpectStats::TaskExecutionComplete(8),
        ExpectStats::TaskEmit(4));

    test.start();
    {
        test.startQuery(std::move(query));

        ASSERT_TRUE(ctrl1->waitUntilOpened());
        EXPECT_FALSE(ctrl1->wasClosed());

        ASSERT_TRUE(ctrl2->waitUntilOpened());
        EXPECT_FALSE(ctrl2->wasClosed());

        ctrl1->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl1->injectData(identifiableData(2), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl2->injectData(identifiableData(3), NUMBER_OF_TUPLES_PER_BUFFER);
        ctrl2->injectData(identifiableData(4), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(4));

        /// Wait for the query to reach Running state before stopping, to prevent the shutdown
        /// from racing the setup callback that reports the Running state.
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }

    auto buffers = sinkCtrl->takeBuffers();
    test.stop();

    ASSERT_TRUE(ctrl1->waitUntilDestroyed());
    ASSERT_TRUE(ctrl2->waitUntilDestroyed());
}

/// ┌──────┐
/// │ Sink │ <-- Destroyed but not stopped
/// └───▲──┘
///     │
/// ┌───┴──┐
/// │ succ │ <-- Destroyed but not stopped
/// └───▲──┘
///     │
/// ┌───┴──┐
/// │ fail │ <-- FAILS during stop.
/// └───▲──┘     Triggers QueryFailure and disposes the rest of the query plan
///     │
/// ┌───┴──┐
/// │ good │ <-- Should stop gracefully
/// └───▲──┘
///     │
/// ┌───┴──┐
/// │ src  │ <-- Produces EoS
/// └──────┘
TEST_F(QueryEngineTest, failureDuringPipelineStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto src = builder.addSource();
    auto good = builder.addPipeline({src});
    auto fail = builder.addPipeline({good});
    auto succ = builder.addPipeline({fail});
    builder.addSink({succ});
    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;

    test.pipelineControls[fail]->failOnStop = true;

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.expectSourceTermination(id, src, QueryTerminationType::Graceful);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[src]->injectEoS();
        ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));

        ASSERT_TRUE(test.pipelineControls[fail]->waitForDestruction()) << "Pipeline should have been destroyed";
        EXPECT_FALSE(test.pipelineControls[fail]->wasStopped()) << "Pipeline should not have been stopped gracefully";
        EXPECT_TRUE(test.pipelineControls[succ]->waitForDestruction()) << "Successors of failing pipelines should have been destroyed";
        EXPECT_FALSE(test.pipelineControls[succ]->wasStopped()) << "Successors of failing pipelines should not be stopped";
        EXPECT_TRUE(test.pipelineControls[good]->wasStopped()) << "Predecessors of failing pipelines should have been stopped gracefully";
    }
    test.stop();
}

///         ┌──────┐
///         │ sink │ <-- Fail
///         └─▲─▲──┘
///           │ │
///     ┌─────┘ └─────┐
///     │             │
/// ┌───┴──┐      ┌───┴──┐
/// │ succ │ <┐   │ pipe │ <-- Graceful Stop
/// └───▲──┘  │   └───▲──┘
///     │    Fail     │
/// ┌───┴──┐      ┌───┴──┐
/// │ fail │ <┐   │ src2 │ <-- EoS Before src1
/// └───▲──┘  │   └──────┘
///     │     Fail during stop
/// ┌───┴──┐
/// │ src1 │ <-- EoS after src2
/// └──────┘
TEST_F(QueryEngineTest, failureDuringPipelineStopMultipleSources)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto src1 = builder.addSource();
    auto fail = builder.addPipeline({src1});
    auto succ = builder.addPipeline({fail});
    auto src2 = builder.addSource();
    auto pipe = builder.addPipeline({src2});
    auto sink = builder.addSink({succ, pipe});

    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;
    test.pipelineControls[fail]->failOnStop = true;

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.expectSourceTermination(id, src1, QueryTerminationType::Graceful);
    test.expectSourceTermination(id, src2, QueryTerminationType::Graceful);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[src2]->injectEoS();
        ASSERT_TRUE(test.pipelineControls[pipe]->waitForStop())
            << "Pipeline should be stopped after its predecessor source has been stopped";
        EXPECT_TRUE(test.sinkControls[sink]->keepRunning())
            << "Sink should not have been stopped as it is kept alive by the other predecessor";

        test.sourceControls[src1]->injectEoS();
        ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.pipelineControls[fail]->waitForDestruction()) << "Pipeline should be stopped forcefully";
        EXPECT_FALSE(test.pipelineControls[fail]->wasStopped()) << "Pipeline should not be stopped gracefully";

        ASSERT_TRUE(test.pipelineControls[succ]->waitForDestruction()) << "Successor to failing should be stopped forcefully";
        EXPECT_FALSE(test.pipelineControls[succ]->wasStopped()) << "Successor to failing should not be stopped gracefully";

        ASSERT_TRUE(test.sinkControls[sink]->waitForDestruction())
            << "Successor to failing should be stopped forcefully even if one child was stopped gracefully";
        EXPECT_FALSE(test.sinkControls[sink]->wasStopped())
            << "Successor to failing should not be stopped gracefully even if one child was stopped gracefully";
    }
    test.stop();
}

///         ┌──────┐
///         │ sink │ <-- Fail
///         └─▲─▲──┘
///           │ │
///     ┌─────┘ └─────┐
///     │             │
/// ┌───┴──┐      ┌───┴──┐
/// │ succ │ <┐   │ pipe │ <-- Fail
/// └───▲──┘  │   └───▲──┘
///     │    Fail     │
/// ┌───┴──┐      ┌───┴──┐
/// │ fail │ <┐   │ src2 │ <-- Does not receive EoS but should fail on QEP Failure
/// └───▲──┘  │   └──────┘
///     │     Fail during stop
/// ┌───┴──┐
/// │ src1 │ <-- EoS before src2
/// └──────┘
TEST_F(QueryEngineTest, failureDuringPipelineStopMultipleSourcesRaceBetweenFailAndEoS)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto src1 = builder.addSource();
    auto fail = builder.addPipeline({src1});
    auto succ = builder.addPipeline({fail});
    auto src2 = builder.addSource();
    auto pipe = builder.addPipeline({src2});
    auto sink = builder.addSink({succ, pipe});

    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;
    test.pipelineControls[fail]->failOnStop = true;

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.expectSourceTermination(id, src1, QueryTerminationType::Graceful);

    /// The query engine does not explicitly notify src2 so it cannot report query failure. This could arguably be improved.
    /// test.expectSourceTermination(id, src2, QueryTerminationType::Failure);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));

        test.sourceControls[src1]->injectEoS();

        ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.pipelineControls[fail]->waitForDestruction()) << "Pipeline should be stopped forcefully";
        ASSERT_TRUE(test.pipelineControls[pipe]->waitForDestruction())
            << "Pipeline should be stopped after its predecessor source has been stopped";
        ASSERT_TRUE(test.pipelineControls[succ]->waitForDestruction()) << "Successor to failing should be stopped forcefully";
        ASSERT_TRUE(test.sinkControls[sink]->waitForDestruction())
            << "Successor to failing should be stopped forcefully even if one child was stopped gracefully";

        EXPECT_FALSE(test.pipelineControls[pipe]->wasStopped()) << "Pipeline should have failed because of the QEP failure";
        EXPECT_FALSE(test.pipelineControls[fail]->wasStopped()) << "Pipeline should not be stopped gracefully";
        EXPECT_FALSE(test.pipelineControls[succ]->wasStopped()) << "Successor to failing should not be stopped gracefully";
        EXPECT_FALSE(test.sinkControls[sink]->wasStopped())
            << "Successor to failing should not be stopped gracefully even if one child was stopped gracefully";
    }
    test.stop();
}

/// Hard cleanup (engine shutdown) racing with the setup callback that starts the sources.
TEST_F(QueryEngineTest, shutdownRightAfterPipelineStartCompletes)
{
    TestingHarness test(2, NUMBER_OF_BUFFERS_PER_SOURCE);
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));
    auto pipelineControl = test.pipelineControls[pipeline];
    pipelineControl->blockOnStart = true;

    test.start();
    test.startQuery(std::move(query));
    const auto startEntered = pipelineControl->waitUntilStartEntered();
    /// Releasing the last pipeline start triggers the setup callback; shut down immediately without waiting for Running.
    pipelineControl->unblockStart();
    EXPECT_TRUE(startEntered);
    test.stop();
}

TEST_F(QueryEngineTest, failureDuringPipelineStartWithMultiplePipelines)
{
    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE);
    auto builder = test.buildNewQuery();
    auto source1 = builder.addSource();
    auto failingPipeline = builder.addPipeline({source1});
    builder.addSink({failingPipeline});
    auto holdingPipeline = builder.addPipeline({source1});
    auto latePipeline = builder.addPipeline({holdingPipeline});
    builder.addSink({latePipeline});

    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;
    auto failingPipelineControl = test.pipelineControls[failingPipeline];
    auto holdingPipelineControl = test.pipelineControls[holdingPipeline];
    auto latePipelineControl = test.pipelineControls[latePipeline];
    failingPipelineControl->failOnStart = true;
    failingPipelineControl->blockOnStart = true;
    holdingPipelineControl->blockOnStart = true;
    latePipelineControl->blockOnStart = true;

    test.expectQueryStatusEvents(id, {QueryStatus::Failed});

    test.start();
    {
        test.startQuery(std::move(query));

        const auto allPipelineStartsEntered = failingPipelineControl->waitUntilStartEntered()
            && holdingPipelineControl->waitUntilStartEntered() && latePipelineControl->waitUntilStartEntered();
        if (!allPipelineStartsEntered)
        {
            failingPipelineControl->unblockStart();
            holdingPipelineControl->unblockStart();
            latePipelineControl->unblockStart();
            FAIL() << "Not all pipeline starts were entered";
        }

        failingPipelineControl->unblockStart();
        const auto queryTerminated = test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT);
        if (!queryTerminated)
        {
            latePipelineControl->unblockStart();
            holdingPipelineControl->unblockStart();
            ADD_FAILURE() << "Query did not terminate after its pipeline failed during startup";
        }
        else
        {
            latePipelineControl->unblockStart();
            const auto latePipelineStarted = latePipelineControl->waitForStart();
            holdingPipelineControl->unblockStart();

            EXPECT_TRUE(latePipelineStarted);
            EXPECT_TRUE(holdingPipelineControl->waitForStart());
            EXPECT_TRUE(latePipelineControl->waitForDestruction());
        }
    }
    test.stop();
}

TEST_F(QueryEngineTest, failureDuringPipelineStartWithMultipleSources)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source1 = builder.addSource();
    auto failingPipeline = builder.addPipeline({source1});
    auto failingPipelineSuccessor = builder.addPipeline({failingPipeline});
    auto source2 = builder.addSource();
    auto pipeline = builder.addPipeline({source2});
    builder.addSink({failingPipelineSuccessor, pipeline});

    auto query = test.addNewQuery(std::move(builder));
    auto id = query->queryId;
    test.pipelineControls[failingPipeline]->failOnStart = true;

    test.expectQueryStatusEvents(id, {QueryStatus::Failed});

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleQueryWithTwoSourcesWaitingForTwoStops)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source1 = builder.addSource();
    auto source2 = builder.addSource();
    auto sink = builder.addSink({builder.addPipeline({source1, source2})});
    auto query = test.addNewQuery(std::move(builder));

    auto ctrl1 = test.sourceControls[source1];
    auto ctrl2 = test.sourceControls[source2];
    auto sinkCtrl = test.sinkControls[sink];
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source1, QueryTerminationType::Graceful);
    test.expectSourceTermination(test.queryId(0), source2, QueryTerminationType::Graceful);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        ASSERT_TRUE(ctrl1->waitUntilOpened());
        EXPECT_FALSE(ctrl1->wasClosed());

        ASSERT_TRUE(ctrl2->waitUntilOpened());
        EXPECT_FALSE(ctrl2->wasClosed());

        ASSERT_TRUE(ctrl1->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER + 0));
        ASSERT_TRUE(ctrl1->injectData(identifiableData(2), NUMBER_OF_TUPLES_PER_BUFFER + 1));
        ASSERT_TRUE(ctrl2->injectData(identifiableData(3), NUMBER_OF_TUPLES_PER_BUFFER + 2));
        ASSERT_TRUE(ctrl2->injectData(identifiableData(4), NUMBER_OF_TUPLES_PER_BUFFER + 3));
        ASSERT_TRUE(ctrl1->injectEoS());

        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(4));

        ASSERT_TRUE(ctrl2->injectData(identifiableData(5), NUMBER_OF_TUPLES_PER_BUFFER + 4));
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(5));
        ASSERT_TRUE(ctrl2->injectData(identifiableData(6), NUMBER_OF_TUPLES_PER_BUFFER + 5));
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(6));
        ASSERT_TRUE(ctrl2->injectEoS());

        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();

    auto buffers = sinkCtrl->takeBuffers();
    ASSERT_TRUE(ctrl1->waitUntilDestroyed());
    ASSERT_TRUE(ctrl2->waitUntilDestroyed());
}

TEST_F(QueryEngineTest, singleQueryWithManySources)
{
    constexpr size_t numberOfSources = 100;
    constexpr size_t numberOfBuffersBeforeTermination = 200;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfSources);
    auto builder = test.buildNewQuery();
    std::vector<QueryPlanBuilder::identifier_t> sources;
    sources.reserve(numberOfSources);
    for (size_t i = 0; i < numberOfSources; i++)
    {
        sources.push_back(builder.addSource());
    }

    auto sink = builder.addSink({builder.addPipeline(sources)});
    auto query = test.addNewQuery(std::move(builder));

    std::vector<std::shared_ptr<TestSourceControl>> sourcesCtrls;
    std::ranges::transform(
        sources,
        std::back_inserter(sourcesCtrls),
        [&](auto identifier)
        {
            test.expectSourceTermination(test.queryId(0), identifier, QueryTerminationType::Graceful);
            return test.sourceControls[identifier];
        });

    auto sinkCtrl = test.sinkControls[sink];
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        DataGenerator dataGenerator;
        dataGenerator.start(std::move(sourcesCtrls));
        ASSERT_TRUE(sinkCtrl->waitForNumberOfReceivedBuffersOrMore(numberOfBuffersBeforeTermination));
        dataGenerator.stop();

        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();
}

/// Apparently Sources are not notified if on of the sources fails
/// The Mocked QueryStatusListener does not receive source termination for all sources except the failed source
TEST_F(QueryEngineTest, singleQueryWithManySourcesOneOfThemFails)
{
    constexpr size_t numberOfSources = 10;
    constexpr size_t numberOfBuffersBeforeFailure = 5;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfSources);
    auto builder = test.buildNewQuery();
    std::vector<QueryPlanBuilder::identifier_t> sources;
    sources.reserve(numberOfSources);
    for (size_t i = 0; i < numberOfSources; i++)
    {
        sources.push_back(builder.addSource());
    }

    auto sink = builder.addSink({builder.addPipeline(sources)});
    auto query = test.addNewQuery(std::move(builder));

    std::vector<std::shared_ptr<TestSourceControl>> sourcesCtrls;
    std::ranges::transform(sources, std::back_inserter(sourcesCtrls), [&](auto identifier) { return test.sourceControls[identifier]; });

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    /// Overwrite Source 0 to expect source failure.
    test.expectSourceTermination(test.queryId(0), sources[0], QueryTerminationType::Failure);

    auto sinkCtrl = test.sinkControls[sink];

    test.start();
    {
        test.startQuery(std::move(query));
        /// Source activity can precede the Running notification. Wait before triggering termination.
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        DataGenerator<FailAfter<numberOfBuffersBeforeFailure, 0>> dataGenerator;
        dataGenerator.start(sourcesCtrls);
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        dataGenerator.stop();
    }

    for (const auto& ctrl : sourcesCtrls)
    {
        ASSERT_TRUE(ctrl->waitUntilDestroyed());
        ASSERT_TRUE(ctrl->wasOpened());
    }
    test.stop();
}

TEST_F(QueryEngineTest, RaceBetweenFailureAndEOS)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto failingPipeline = builder.addPipeline({source});
    builder.addSink({failingPipeline});

    auto query = test.addNewQuery(std::move(builder));
    test.pipelineControls[failingPipeline]->throwOnNthInvocation = 1;
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});

    test.start();
    {
        auto queryId = query->queryId;
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(identifiableData(1), 1);
        test.sourceControls[source]->injectEoS();
        ASSERT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();
}

TEST_F(QueryEngineTest, ManyQueriesWithTwoSources)
{
    constexpr size_t numberOfSources = 2;
    constexpr size_t numberOfQueries = 10;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfSources * numberOfQueries);

    std::vector<QueryPlanBuilder::identifier_t> sources;
    std::vector<QueryPlanBuilder::identifier_t> sinks;
    std::vector<std::unique_ptr<ExecutableQueryPlan>> queryPlans;
    for (size_t i = 0; i < numberOfQueries; i++)
    {
        auto builder = test.buildNewQuery();
        auto source1 = builder.addSource();
        auto source2 = builder.addSource();
        sources.push_back(source1);
        sources.push_back(source2);
        sinks.push_back(builder.addSink({builder.addPipeline({source1, source2})}));
        queryPlans.push_back(test.addNewQuery(std::move(builder)));
    }

    std::vector<std::shared_ptr<TestSourceControl>> sourcesCtrls;
    std::vector<std::shared_ptr<TestSinkController>> sinkCtrls;

    for (const auto& [index, _] : queryPlans | views::enumerate)
    {
        sourcesCtrls.push_back(test.sourceControls[sources[index * 2]]);
        sourcesCtrls.push_back(test.sourceControls[sources[(index * 2) + 1]]);
        sinkCtrls.push_back(test.sinkControls[sinks[index]]);
        test.expectSourceTermination(test.queryId(index), sources[index * 2], QueryTerminationType::Graceful);
        test.expectSourceTermination(test.queryId(index), sources[(index * 2) + 1], QueryTerminationType::Graceful);
        test.expectQueryStatusEvents(test.queryId(index), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    }

    test.start();
    {
        DataGenerator dataGenerator;
        dataGenerator.start(sourcesCtrls);
        auto queryIds = queryPlans
            | std::views::transform(
                            [&test](std::unique_ptr<ExecutableQueryPlan>& query) -> QueryId
                            {
                                auto queryId = query->queryId;
                                test.startQuery(std::move(query));
                                return queryId;
                            })
            | std::ranges::to<std::vector<QueryId>>();

        for (const auto& queryId : queryIds)
        {
            ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        }

        ASSERT_TRUE(sinkCtrls[0]->waitForNumberOfReceivedBuffersOrMore(2));
        dataGenerator.stop();

        for (const auto& queryId : queryIds)
        {
            ASSERT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        }
    }

    for (const auto& testSourceControl : sourcesCtrls)
    {
        ASSERT_TRUE(testSourceControl->waitUntilDestroyed());
    }
    test.stop();
}

/// This test creates 10 QueryPlans (each with two sources one intermediate pipeline and a sink)
/// The TestDataGenerator will emit a failure on the 0th source (for QueryId 1)
/// We expect QueryId 1 to terminate without internal intervention and the query failed status to be emitted (likewise for the source)
/// All other queries should be uneffected, which is verified by them not terminating and still receiving data
/// We expect QueryId 2 to be terminated by an internal stop (qm->stop(2)).
/// Lastly all other queries are terminated via EoS
TEST_F(QueryEngineTest, ManyQueriesWithTwoSourcesOneSourceFails)
{
    constexpr size_t numberOfSources = 2;
    constexpr size_t numberOfQueries = 10;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfQueries * numberOfSources);

    std::vector<QueryPlanBuilder::identifier_t> sources;
    std::vector<QueryPlanBuilder::identifier_t> sinks;
    std::vector<std::unique_ptr<ExecutableQueryPlan>> queryPlans;
    for (size_t i = 0; i < numberOfQueries; i++)
    {
        auto builder = test.buildNewQuery();
        auto source1 = builder.addSource();
        auto source2 = builder.addSource();
        sources.push_back(source1);
        sources.push_back(source2);
        sinks.push_back(builder.addSink({builder.addPipeline({source1, source2})}));
        queryPlans.push_back(test.addNewQuery(std::move(builder)));
    }

    std::vector<std::shared_ptr<TestSourceControl>> sourcesCtrls;
    std::vector<std::shared_ptr<TestSinkController>> sinkCtrls;

    /// Query 1 is terminated by an Failure of source 0
    sourcesCtrls.push_back(test.sourceControls[sources[0]]);
    sourcesCtrls.push_back(test.sourceControls[sources[1]]);
    sinkCtrls.push_back(test.sinkControls[sinks[0]]);
    test.expectSourceTermination(test.queryId(0), sources[0], QueryTerminationType::Failure);
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});

    /// Query 2 is terminated by an internal stop
    sourcesCtrls.push_back(test.sourceControls[sources[2]]);
    sourcesCtrls.push_back(test.sourceControls[sources[3]]);
    sinkCtrls.push_back(test.sinkControls[sinks[1]]);
    test.expectQueryStatusEvents(test.queryId(1), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    /// Rest of the queries are terminated by external stop via eos
    for (size_t index = 2; const auto& query : queryPlans | std::ranges::views::drop(2))
    {
        sourcesCtrls.push_back(test.sourceControls[sources[index * 2]]);
        sourcesCtrls.push_back(test.sourceControls[sources[(index * 2) + 1]]);
        sinkCtrls.push_back(test.sinkControls[sinks[index]]);
        test.expectSourceTermination(test.queryId(index), sources[index * 2], QueryTerminationType::Graceful);
        test.expectSourceTermination(test.queryId(index), sources[(index * 2) + 1], QueryTerminationType::Graceful);
        test.expectQueryStatusEvents(test.queryId(index), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
        index++;
    }

    test.start();
    {
        /// start all queries
        for (auto& query : queryPlans)
        {
            auto queryId = query->queryId;
            test.startQuery(std::move(query));
            ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        }

        /// Source activity can precede the Running notification, so a query could fail before reporting Running.
        /// Only generate data once every query has reported Running.
        DataGenerator<FailAfter<3, 0>> dataGenerator;
        dataGenerator.start(sourcesCtrls);

        /// Expect Query 1 to be terminated by the failure.
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        /// Expect all other queries to be still running
        for (size_t idx = 1; auto& query : queryPlans | std::ranges::views::drop(1))
        {
            EXPECT_FALSE(test.waitForQepTermination(test.queryId(idx), std::chrono::milliseconds(10)));
            idx++;
        }

        /// Internally stop Query 2 and wait for termination
        test.stopQuery(test.queryId(1));
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(1), DEFAULT_LONG_AWAIT_TIMEOUT));

        /// Externally stop all other queries via EoS from the datagenerator
        dataGenerator.stop();
        for (size_t idx = 2; auto& query : queryPlans | std::ranges::views::drop(2))
        {
            ASSERT_TRUE(test.waitForQepTermination(test.queryId(idx), DEFAULT_LONG_AWAIT_TIMEOUT));
            idx++;
        }
    }

    for (const auto& testSourceControl : sourcesCtrls)
    {
        ASSERT_TRUE(testSourceControl->waitUntilDestroyed());
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleQueryWithTwoSourceExternalStop)
{
    constexpr size_t numberOfSources = 2;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, numberOfSources * NUMBER_OF_BUFFERS_PER_SOURCE);
    auto builder = test.buildNewQuery();
    auto source1 = builder.addSource();
    auto source2 = builder.addSource();
    auto pipeline = builder.addPipeline({source1, source2});
    auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.sourceControls[source1]->waitUntilOpened());
        ASSERT_TRUE(test.sourceControls[source2]->waitUntilOpened());

        test.sourceControls[source1]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source1]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source2]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        ASSERT_TRUE(test.sinkControls[sink]->waitForNumberOfReceivedBuffersOrMore(3));
        test.stopQuery(test.queryId(0));
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.sourceControls[source1]->waitUntilDestroyed());
        ASSERT_TRUE(test.sourceControls[source2]->waitUntilDestroyed());
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleQueryWithSlowlyFailingSourceDuringEngineTermination)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));

    /// Statistics. 1 Query Start/Stop with 2 pipelines and 0 data emitted
    ///   Query Stop/Failure and Pipelines are not terminated due to engine shutdown

    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(0),
        ExpectStats::QueryFail(0),
        ExpectStats::PipelineStart(2),
        ExpectStats::PipelineStop(0),
        ExpectStats::TaskExecutionStart(0),
        ExpectStats::TaskExecutionComplete(0),
        ExpectStats::TaskEmit(0));

    test.sourceControls[source]->failDuringOpen(DEFAULT_AWAIT_TIMEOUT);
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running});

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.sinkControls[sink]->waitForStart());
        ASSERT_TRUE(test.pipelineControls[pipeline]->waitForStart());
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleQueryWithSlowlyFailingSourceDuringQueryPlanTermination)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));

    /// Statistics. 1 Query Start/Stop with 2 pipelines and 0 data emitted
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::QueryStopRequest(1),
        ExpectStats::PipelineStart(2),
        ExpectStats::PipelineStop(2),
        ExpectStats::TaskExecutionStart(0),
        ExpectStats::TaskExecutionComplete(0),
        ExpectStats::TaskEmit(0));

    test.sourceControls[source]->failDuringOpen(DEFAULT_LONG_AWAIT_TIMEOUT);
    test.expectQueryStatusEvents(query->queryId, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.sinkControls[sink]->waitForStart());
        ASSERT_TRUE(test.pipelineControls[pipeline]->waitForStart());
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stopQuery(test.queryId(0));
        /// Termination only happens after the source has failed so we have to wait at least as long
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), 2 * DEFAULT_LONG_AWAIT_TIMEOUT));
    }
    test.stop();
}

template <typename T>
auto IsInInclusiveRange(T lo, T hi)
{
    return ::testing::AllOf(::testing::Ge(lo), ::testing::Le(hi));
}

TEST_F(QueryEngineTest, singleQueryWithPipelineFailure)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.pipelineControls[pipeline]->throwOnNthInvocation = 2;

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.sinkControls[sink]->waitForStart());
        ASSERT_TRUE(test.pipelineControls[pipeline]->waitForStart());
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);

        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.sourceControls[source]->waitUntilDestroyed());
        EXPECT_THAT(test.pipelineControls[pipeline]->invocations.load(), IsInInclusiveRange(2, 4));

        /// There is a race between tasks emitted from pipeline 1 to be processed by the sink pipeline and the query termination
        /// caused by the pipeline failure. Any result between 0 and 3 invocation of the sink pipeline is valid.
        EXPECT_THAT(test.sinkControls[sink]->invocations.load(), IsInInclusiveRange(0, 3));
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleSourceWithMultipleSuccessors)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline1 = builder.addPipeline({source});
    auto pipeline2 = builder.addPipeline({source});
    auto pipeline3 = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline1, pipeline2, pipeline3});

    auto query = test.addNewQuery(std::move(builder));
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.sinkControls[sink]->waitForStart());
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectEoS();

        ASSERT_TRUE(test.sinkControls[sink]->waitForNumberOfReceivedBuffersOrMore(4 * 3));
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.sourceControls[source]->waitUntilDestroyed());
        EXPECT_TRUE(test.pipelineControls[pipeline1]->wasStopped());
        EXPECT_TRUE(test.pipelineControls[pipeline2]->wasStopped());
        EXPECT_TRUE(test.pipelineControls[pipeline3]->wasStopped());
    }
    test.stop();
}

TEST_F(QueryEngineTest, singleSourceWithMultipleSuccessorsSourceFailure)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline1 = builder.addPipeline({source});
    auto pipeline2 = builder.addPipeline({source});
    auto pipeline3 = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline1, pipeline2, pipeline3});

    auto query = test.addNewQuery(std::move(builder));
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Failure);


    /// There is a race between the source failure and the query termination (Which is intended).
    /// Both results are fine, as long as the pipeline was executed or has expired as the number of buffers multiplied by source successors.
    std::atomic<size_t> pipelinesCompletedOrExpired = 0;

    /// Count number of completed non-sink tasks
    EXPECT_CALL(*test.stats.listener, onEvent(::testing::VariantWith<TaskExecutionComplete>(::testing::_)))
        .WillRepeatedly(
            ::testing::Invoke(
                [&](Event event)
                {
                    const auto& completion = std::get<TaskExecutionComplete>(event);
                    if (completion.pipelineId != test.pipelineIds.at(sink))
                    {
                        ++pipelinesCompletedOrExpired;
                    }
                }));

    /// Count number of expired Non-Sink tasks
    EXPECT_CALL(*test.stats.listener, onEvent(::testing::VariantWith<TaskExpired>(::testing::_)))
        .WillRepeatedly(
            ::testing::Invoke(
                [&](Event event)
                {
                    const auto& expired = std::get<TaskExpired>(event);
                    if (expired.pipelineId != test.pipelineIds.at(sink))
                    {
                        ++pipelinesCompletedOrExpired;
                    }
                }));

    test.start();
    {
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.sinkControls[sink]->waitForStart());
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));

        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectData(std::vector(DEFAULT_BUFFER_SIZE, std::byte(0)), NUMBER_OF_TUPLES_PER_BUFFER);
        test.sourceControls[source]->injectError("I should fail here!");

        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        ASSERT_TRUE(test.sourceControls[source]->waitUntilDestroyed());
        EXPECT_FALSE(test.pipelineControls[pipeline1]->wasStopped());
        EXPECT_FALSE(test.pipelineControls[pipeline2]->wasStopped());
        EXPECT_FALSE(test.pipelineControls[pipeline3]->wasStopped());
    }

    /// Delay engine shutdown to ensure all tasks have either completed or expired
    std::this_thread::sleep_for(DEFAULT_AWAIT_TIMEOUT);

    test.stop();

    EXPECT_EQ(pipelinesCompletedOrExpired.load(), 3 * 4) << "Expected 4 Buffers for each of 3 pipeline to be either processed or expire";
}

TEST_F(QueryEngineTest, SingleQueryWithRepeatingSink)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto sink = builder.addSink({source});
    auto query = test.addNewQuery(std::move(builder));
    test.sinkControls[sink]->repeatCount = 3;
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);

    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::PipelineStart(1), /// Sink
        ExpectStats::PipelineStop(1),
        ExpectStats::TaskExecutionStart(5), ///  Sink + Sink* repeatCount + Sink (EoS watermark buffer, never repeated)
        ExpectStats::TaskExecutionComplete(5),
        ExpectStats::TaskEmit(3)); /// (Source Emits to P1) not counted, (Sink emits to Sink) * repeatCount

    {
        test.start();
        auto queryId = query->queryId;
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(identifiableData(1), 32);
        test.sourceControls[source]->injectEoS();
        EXPECT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stop();
    }
}

TEST_F(QueryEngineTest, SingleQueryWithRepeatingPipeline)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));
    test.pipelineControls[pipeline]->repeatCount = 3;
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);

    /// NOLINTBEGIN(readability-magic-numbers) These are the results I expect
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::PipelineStart(2), /// P1 + Sink
        ExpectStats::PipelineStop(2),
        ExpectStats::TaskExecutionStart(7), /// P1 + P1 * repeatCount + Sink + (P1 + Sink) for the EoS watermark buffer
        ExpectStats::TaskExecutionComplete(7),
        ExpectStats::TaskEmit(5)); /// (Source Emits to P1) not counted, (P1 emits to P1) * repeatCount, P1 emits to Sink twice
    /// NOLINTEND(readability-magic-numbers)
    {
        test.start();
        auto queryId = query->queryId;
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(identifiableData(1), 32);
        test.sourceControls[source]->injectEoS();
        EXPECT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stop();
    }
}

TEST_F(QueryEngineTest, SingleQueryWithRepeatingSinkDuringQueryStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));
    test.sinkControls[sink]->repeatCountDuringStop = 3;

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);
    /// NOLINTBEGIN(readability-magic-numbers) These are the results I expect
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::PipelineStart(2), /// P1 + Sink
        ExpectStats::PipelineStop(5), /// P1 + (Sink * Repeated) + Sink
        ExpectStats::TaskExecutionStart(4), /// (data buffer + EoS watermark buffer) * (P1 + Sink)
        ExpectStats::TaskExecutionComplete(4),
        ExpectStats::TaskEmit(2)); /// P1 emits both buffers to Sink
    /// NOLINTEND(readability-magic-numbers)

    {
        test.start();
        auto queryId = query->queryId;
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(identifiableData(1), 32);
        test.sourceControls[source]->injectEoS();
        EXPECT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stop();
    }
}

TEST_F(QueryEngineTest, SingleQueryWithMultipleSinksDuringQueryStopOneIsRepeated)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    auto source = builder.addSource();
    auto pipeline = builder.addPipeline({source});
    auto sink1 = builder.addSink({pipeline});
    builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));
    test.sinkControls[sink1]->repeatCountDuringStop = 2;

    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    test.expectSourceTermination(test.queryId(0), source, QueryTerminationType::Graceful);
    /// NOLINTBEGIN(readability-magic-numbers) These are the results I expect
    test.stats.expect(
        ExpectStats::QueryStart(1),
        ExpectStats::QueryStop(1),
        ExpectStats::PipelineStart(3), /// P1 + Sink1 + Sink2
        ExpectStats::PipelineStop(5), /// P1 + (Sink1 * Repeated) + Sink1 + Sink2
        ExpectStats::TaskExecutionStart(6), /// (data buffer + EoS watermark buffer) * (P1 + Sink1 + Sink2)
        ExpectStats::TaskExecutionComplete(6),
        ExpectStats::TaskEmit(4)); /// P1 emits both buffers to Sink1 and Sink2
    /// NOLINTEND(readability-magic-numbers)

    {
        test.start();
        auto queryId = query->queryId;
        test.startQuery(std::move(query));
        ASSERT_TRUE(test.waitForQepRunning(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
        test.sourceControls[source]->injectData(identifiableData(1), 32);
        test.sourceControls[source]->injectEoS();
        EXPECT_TRUE(test.waitForQepTermination(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        test.stop();
    }
}

TEST_F(QueryEngineTest, ManyQueriesWithTwoSourcesAndPipelineFailures)
{
    constexpr size_t numberOfSources = 2;
    constexpr size_t numberOfQueries = 10;
    constexpr size_t failAfterNInvocations = 2;

    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfQueries * numberOfSources);

    std::vector<QueryPlanBuilder::identifier_t> sources;
    std::vector<QueryPlanBuilder::identifier_t> pipelines;
    std::vector<QueryPlanBuilder::identifier_t> sinks;
    std::vector<std::unique_ptr<ExecutableQueryPlan>> queryPlans;
    for (size_t i = 0; i < numberOfQueries; i++)
    {
        auto builder = test.buildNewQuery();
        auto source1 = builder.addSource();
        auto source2 = builder.addSource();
        auto pipeline1 = builder.addPipeline({source1, source2});
        auto pipeline2 = builder.addPipeline({source1, source2});
        sources.push_back(source1);
        sources.push_back(source2);
        pipelines.push_back(pipeline1);
        sinks.push_back(builder.addSink({pipeline1, pipeline2}));
        queryPlans.push_back(test.addNewQuery(std::move(builder)));
        test.pipelineControls[pipeline1]->repeatCount = 1;
        test.pipelineControls[pipeline2]->repeatCountDuringStop = 1;
    }

    std::vector<std::shared_ptr<TestSourceControl>> sourcesCtrls;
    std::vector<std::shared_ptr<TestSinkController>> sinkCtrls;

    /// Query 1 is terminated by an end of stream
    sourcesCtrls.push_back(test.sourceControls[sources[0]]);
    sourcesCtrls.push_back(test.sourceControls[sources[1]]);
    sinkCtrls.push_back(test.sinkControls[sinks[0]]);
    test.expectSourceTermination(test.queryId(0), sources[0], QueryTerminationType::Graceful);
    test.expectSourceTermination(test.queryId(0), sources[1], QueryTerminationType::Graceful);
    test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    /// Rest of the queries are failing due to pipeline errors on pipeline 1
    for (size_t index = 1; const auto& query : queryPlans | std::ranges::views::drop(1))
    {
        test.pipelineControls[pipelines[index]]->throwOnNthInvocation = failAfterNInvocations;
        sourcesCtrls.push_back(test.sourceControls[sources[index * 2]]);
        sourcesCtrls.push_back(test.sourceControls[sources[(index * 2) + 1]]);
        sinkCtrls.push_back(test.sinkControls[sinks[index]]);
        test.expectQueryStatusEvents(test.queryId(index), {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
        index++;
    }

    test.start();
    {
        /// start all queries
        for (auto& query : queryPlans)
        {
            auto queryId = query->queryId;
            test.startQuery(std::move(query));
            ASSERT_TRUE(test.waitForQepRunning(queryId, DEFAULT_LONG_AWAIT_TIMEOUT));
        }

        /// Source activity can precede the Running notification, so a query could fail before reporting Running.
        /// Only generate data once every query has reported Running.
        DataGenerator dataGenerator;
        dataGenerator.start(sourcesCtrls);

        /// Expect all other queries to have failed
        for (size_t idx = 1; auto& query : queryPlans | std::ranges::views::drop(1))
        {
            ASSERT_TRUE(test.waitForQepTermination(test.queryId(idx), DEFAULT_LONG_AWAIT_TIMEOUT));
            idx++;
        }

        /// Query 1 should be alive
        ASSERT_FALSE(test.waitForQepTermination(test.queryId(0), DEFAULT_AWAIT_TIMEOUT));

        /// Externally stop all other queries via EoS from the datagenerator
        dataGenerator.stop();
        /// Expect Query 1 to be terminated by end of stream.
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(0), DEFAULT_LONG_AWAIT_TIMEOUT));
    }

    for (const auto& testSourceControl : sourcesCtrls)
    {
        ASSERT_TRUE(testSourceControl->waitUntilDestroyed());
    }
    test.stop();
}

/// A stop that directly follows a start can be executed by another worker thread before the start.
/// The stop must still take effect: every query has to terminate, whether its start was executed or not.
TEST_F(QueryEngineTest, StopRightAfterStartIsNotLost)
{
    constexpr size_t numberOfQueries = 200;
    TestingHarness test(LARGE_NUMBER_OF_THREADS, NUMBER_OF_BUFFERS_PER_SOURCE * numberOfQueries);

    std::vector<std::unique_ptr<ExecutableQueryPlan>> queryPlans;
    for (size_t i = 0; i < numberOfQueries; i++)
    {
        auto builder = test.buildNewQuery();
        builder.addSink({builder.addPipeline({builder.addSource()})});
        queryPlans.push_back(test.addNewQuery(std::move(builder)));

        /// Depending on how far the start got before the stop, the query was started, is running, or neither.
        const auto queryId = test.queryId(i);
        EXPECT_CALL(*test.status, logQueryStatusChange(queryId, QueryStatus::Started, ::testing::_)).Times(::testing::AtMost(1));
        EXPECT_CALL(*test.status, logQueryStatusChange(queryId, QueryStatus::Running, ::testing::_)).Times(::testing::AtMost(1));
        EXPECT_CALL(*test.status, logSourceTermination(queryId, ::testing::_, ::testing::_, ::testing::_)).Times(::testing::AtMost(1));
        test.expectQueryStatusEvents(queryId, {QueryStatus::Stopped});
    }

    test.start();
    for (auto& plan : queryPlans)
    {
        const auto queryId = plan->queryId;
        test.startQuery(std::move(plan));
        test.stopQuery(queryId);
    }
    for (size_t i = 0; i < numberOfQueries; i++)
    {
        ASSERT_TRUE(test.waitForQepTermination(test.queryId(i), DEFAULT_LONG_AWAIT_TIMEOUT)) << "The stop of query " << i << " was lost";
    }
    test.stop();
}

TEST_F(QueryEngineTest, hardStopRunningQuery)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    const auto sink = builder.addSink({builder.addPipeline({builder.addSource()})});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = test.queryId(0);
    const auto sinkCtrl = test.sinkControls[sink];

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));

    test.stopQuery(id, StopRequestType::HardStop);
    ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    ASSERT_TRUE(sinkCtrl->waitForDestruction());
    EXPECT_FALSE(sinkCtrl->wasStopped());
    test.stop();
}

TEST_F(QueryEngineTest, hardStopEndsStuckGracefulStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    const auto source = builder.addSource();
    /// The graceful stop waits for the tasks of a pipeline only behind another pipeline, a source's successors stop at once.
    const auto upstream = builder.addPipeline({source});
    const auto repeatsTask = builder.addPipeline({upstream});
    builder.addSink({repeatsTask});
    const auto repeatsStop = builder.addSink({builder.addPipeline({builder.addSource()})});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = test.queryId(0);
    test.pipelineControls[repeatsTask]->repeatCount = std::numeric_limits<size_t>::max();
    test.sinkControls[repeatsStop]->repeatCountDuringStop = std::numeric_limits<size_t>::max();

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.sourceControls[source]->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
    const auto& invocations = test.pipelineControls[repeatsTask]->invocations;
    for (auto waited = std::chrono::milliseconds(0); invocations == 0; waited += std::chrono::milliseconds(10))
    {
        ASSERT_LT(waited, DEFAULT_LONG_AWAIT_TIMEOUT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    test.stopQuery(id);
    ASSERT_FALSE(test.waitForQepTermination(id, DEFAULT_AWAIT_TIMEOUT));

    test.stopQuery(id, StopRequestType::HardStop);
    ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    EXPECT_TRUE(test.pipelineControls[repeatsTask]->waitForDestruction());
    EXPECT_TRUE(test.sinkControls[repeatsStop]->waitForDestruction());
    test.stop();
}

/// A stopped query has no tasks left, so a task cannot fail it afterwards.
TEST_F(QueryEngineTest, hardStopLeavesNoTaskBehind)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    const auto source = builder.addSource();
    const auto upstream = builder.addPipeline({source});
    const auto repeatsTask = builder.addPipeline({upstream});
    builder.addSink({repeatsTask});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = test.queryId(0);
    test.pipelineControls[repeatsTask]->repeatCount = std::numeric_limits<size_t>::max();

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    EXPECT_CALL(*test.status, logQueryFailure(id, ::testing::_, ::testing::_)).Times(0);

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.sourceControls[source]->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
    auto& pipeline = *test.pipelineControls[repeatsTask];
    for (auto waited = std::chrono::milliseconds(0); pipeline.invocations == 0; waited += std::chrono::milliseconds(10))
    {
        ASSERT_LT(waited, DEFAULT_LONG_AWAIT_TIMEOUT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    test.stopQuery(id);
    ASSERT_FALSE(test.waitForQepTermination(id, DEFAULT_AWAIT_TIMEOUT));
    test.stopQuery(id, StopRequestType::HardStop);
    ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    pipeline.throwOnNextInvocation = true;
    EXPECT_TRUE(pipeline.waitForDestruction());
    test.stop();
}

/// A failed query has no pipeline left to stop, so the stop of a sink that repeats forever ends.
TEST_F(QueryEngineTest, failureEndsStuckGracefulStop)
{
    TestingHarness test;
    auto builder = test.buildNewQuery();
    const auto source = builder.addSource();
    const auto upstream = builder.addPipeline({source});
    const auto failsLater = builder.addPipeline({upstream});
    builder.addSink({failsLater});
    const auto repeatsStop = builder.addSink({builder.addPipeline({builder.addSource()})});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = test.queryId(0);
    test.pipelineControls[failsLater]->repeatCount = std::numeric_limits<size_t>::max();
    test.sinkControls[repeatsStop]->repeatCountDuringStop = std::numeric_limits<size_t>::max();

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.sourceControls[source]->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
    auto& pipeline = *test.pipelineControls[failsLater];
    for (auto waited = std::chrono::milliseconds(0); pipeline.invocations == 0; waited += std::chrono::milliseconds(10))
    {
        ASSERT_LT(waited, DEFAULT_LONG_AWAIT_TIMEOUT);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    test.stopQuery(id);
    ASSERT_FALSE(test.waitForQepTermination(id, DEFAULT_AWAIT_TIMEOUT));

    pipeline.throwOnNextInvocation = true;
    ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    EXPECT_TRUE(pipeline.waitForDestruction());
    EXPECT_TRUE(test.sinkControls[repeatsStop]->waitForDestruction());
    test.stop();
}

/// A hard stop skips the pipeline stop hooks, so the stages must be destroyed before the query reports Stopped.
TEST_F(QueryEngineTest, hardStopDestroysStagesBeforeReportingStopped)
{
    bool pipelineDestroyedAtStop = false;
    bool sinkDestroyedAtStop = false;
    TestingHarness test;
    auto builder = test.buildNewQuery();
    const auto pipeline = builder.addPipeline({builder.addSource()});
    const auto sink = builder.addSink({pipeline});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = test.queryId(0);
    const auto pipelineCtrl = test.pipelineControls[pipeline];
    const auto sinkCtrl = test.sinkControls[sink];

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});
    EXPECT_CALL(*test.statListener, onEvent(::testing::VariantWith<QueryStop>(::testing::_)))
        .WillOnce(
            [&](auto)
            {
                pipelineDestroyedAtStop = static_cast<bool>(pipelineCtrl->wasDestroyed());
                sinkDestroyedAtStop = static_cast<bool>(sinkCtrl->wasDestroyed());
            });

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));

    test.stopQuery(id, StopRequestType::HardStop);
    ASSERT_TRUE(test.waitForQepTermination(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.stop();
    EXPECT_TRUE(pipelineDestroyedAtStop);
    EXPECT_TRUE(sinkDestroyedAtStop);
}

/// Immediate (0ms) retries stay on the internal queue, so a hard stop must not be starved behind them in the admission queue.
TEST_F(QueryEngineTest, hardStopEndsImmediateRetry)
{
    struct Retry final : ExecutablePipelineStage
    {
        std::atomic_size_t count{0};

        void start(PipelineExecutionContext&) override { }

        void stop(PipelineExecutionContext&) override { }

        void execute(const TupleBuffer& buf, PipelineExecutionContext& ctx) override
        {
            ++count;
            ctx.repeatTask(buf, std::chrono::milliseconds{0});
        }

    protected:
        std::ostream& toString(std::ostream& os) const override { return os; }
    };

    TestingHarness test{1, NUMBER_OF_BUFFERS_PER_SOURCE};
    auto builder = test.buildNewQuery();
    const auto source = builder.addSource();
    builder.addSink({source});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = query->queryId;
    auto retry = std::make_unique<Retry>();
    const auto& count = retry->count;
    query->pipelines.front()->stage = std::move(retry);

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Stopped});

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.sourceControls.at(source)->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
    const auto deadline = std::chrono::steady_clock::now() + DEFAULT_LONG_AWAIT_TIMEOUT;
    while (count < 2)
    {
        ASSERT_LT(std::chrono::steady_clock::now(), deadline);
    }

    test.stopQuery(id, StopRequestType::HardStop);
    EXPECT_TRUE(test.waitForQepTermination(id, DEFAULT_AWAIT_TIMEOUT));
    test.stop();
}

/// A task that throws while a hard stop drops all other references to its pipeline must still report Failed, not Stopped.
TEST_F(QueryEngineTest, hardStopReportsFailureOfThrowingTask)
{
    struct ThrowingStage final : ExecutablePipelineStage
    {
        std::binary_semaphore entered{0};
        std::binary_semaphore resume{0};

        void start(PipelineExecutionContext&) override { }

        void stop(PipelineExecutionContext&) override { }

        void execute(const TupleBuffer&, PipelineExecutionContext&) override
        {
            entered.release();
            EXPECT_TRUE(resume.try_acquire_for(DEFAULT_LONG_AWAIT_TIMEOUT));
            throw TestException("in flight");
        }

    protected:
        std::ostream& toString(std::ostream& os) const override { return os; }
    };

    std::binary_semaphore stopProcessed{0};
    TestingHarness test{2, NUMBER_OF_BUFFERS_PER_SOURCE};
    auto builder = test.buildNewQuery();
    const auto source = builder.addSource();
    builder.addSink({source});
    auto query = test.addNewQuery(std::move(builder));
    const auto id = query->queryId;
    auto stage = std::make_unique<ThrowingStage>();
    auto& gate = *stage;
    query->pipelines.front()->stage = std::move(stage);

    test.expectQueryStatusEvents(id, {QueryStatus::Started, QueryStatus::Running, QueryStatus::Failed});
    EXPECT_CALL(*test.statListener, onEvent(::testing::VariantWith<QueryStopRequest>(::testing::_)))
        .WillOnce([&](auto) { stopProcessed.release(); });

    test.start();
    test.startQuery(std::move(query));
    ASSERT_TRUE(test.waitForQepRunning(id, DEFAULT_LONG_AWAIT_TIMEOUT));
    test.sourceControls.at(source)->injectData(identifiableData(1), NUMBER_OF_TUPLES_PER_BUFFER);
    ASSERT_TRUE(gate.entered.try_acquire_for(DEFAULT_LONG_AWAIT_TIMEOUT));

    test.stopQuery(id, StopRequestType::HardStop);
    EXPECT_TRUE(stopProcessed.try_acquire_for(DEFAULT_LONG_AWAIT_TIMEOUT));
    EXPECT_TRUE(test.sourceControls.at(source)->waitUntilDestroyed());

    gate.resume.release();
    EXPECT_TRUE(test.waitForQepTermination(id, DEFAULT_AWAIT_TIMEOUT));
    test.stop();
}
}
