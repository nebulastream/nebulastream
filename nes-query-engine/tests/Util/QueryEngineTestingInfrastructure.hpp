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

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <future>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <random>
#include <semaphore>
#include <stop_token>
#include <thread>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <unistd.h>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Listeners/AbstractQueryStatusListener.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Sources/SourceHandle.hpp>
#include <Util/Overloaded.hpp>
#include <folly/Synchronized.h>
#include <gmock/gmock.h>
#include <gtest/gtest-assertion-result.h>
#include <gtest/gtest.h>
#include <BackpressureManager.hpp>
#include <CompiledQueryPlan.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <ExecutableQueryPlan.hpp>
#include <Interfaces.hpp>
#include <QueryEngine.hpp>
#include <QueryEngineStatisticListener.hpp>
#include <QueryStatus.hpp>
#include <RunningQueryPlan.hpp>
#include <Task.hpp>
#include <TestSource.hpp>

namespace NES
{
static constexpr size_t DEFAULT_BUFFER_SIZE = 8192;
static constexpr uint32_t POOLED_BUFFER_SIZE = 8192;
static constexpr uint32_t NUMBER_OF_POOLED_BUFFERS = 1024;
static constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
static constexpr double UNPOOLED_MEMORY_FRACTION = 0.9;
static constexpr size_t TOTAL_MEMORY_IN_BYTES = 10 * static_cast<size_t>(NUMBER_OF_POOLED_BUFFERS) * POOLED_BUFFER_SIZE;
static constexpr size_t NUMBER_OF_TUPLES_PER_BUFFER = 23;
static constexpr size_t NUMBER_OF_BUFFERS_PER_SOURCE = 300;
static constexpr size_t NUMBER_OF_THREADS = 2;
static constexpr size_t LARGE_NUMBER_OF_THREADS = 8;
constexpr std::chrono::milliseconds DEFAULT_AWAIT_TIMEOUT = std::chrono::milliseconds(1000);
constexpr std::chrono::milliseconds DEFAULT_LONG_AWAIT_TIMEOUT = std::chrono::milliseconds(10000);

/// Creates raw TupleBuffer data based on a recognizable pattern which can later be identified using `verifyIdentifier`.
std::vector<std::byte> identifiableData(size_t identifier);
bool verifyIdentifier(const TupleBuffer& buffer, size_t identifier);

/// Mock Implementation of the QueryEngineStatisticListener. This can be used to verify that certain
/// statistic events have been emitted during test execution.
class TestQueryStatisticListener : public QueryEngineStatisticListener
{
public:
    MOCK_METHOD(void, onEvent, (Event), (override));
};

/// Mock implementation for the QueryStatusListener. This allows to verify query status events, e.g. `Running`, `Stopped`.
/// Note that the `Register` event will never be emitted by the `QueryEngine` as this is not handled by the `QueryEngine`
struct ExpectStats
{
    std::shared_ptr<TestQueryStatisticListener> listener;

#define STAT_TYPE(Name) \
    struct Name \
    { \
        size_t lower; \
        size_t upper; \
        Name(size_t lower, size_t upper) : lower(lower), upper(upper) { } \
        Name(size_t exact) : lower(exact), upper(exact) { } \
    }; \
\
    void apply(Name v) \
    { \
        EXPECT_CALL(*listener, onEvent(::testing::VariantWith<NES::Name>(::testing::_))).Times(::testing::Between(v.lower, v.upper)); \
    }
    STAT_TYPE(QueryStart);
    STAT_TYPE(QueryStop);
    STAT_TYPE(QueryStopRequest);
    STAT_TYPE(QueryFail);
    STAT_TYPE(PipelineStart);
    STAT_TYPE(PipelineStop);
    STAT_TYPE(TaskExecutionStart);
    STAT_TYPE(TaskExecutionComplete);
    STAT_TYPE(TaskExpired);
    STAT_TYPE(TaskEmit);

    explicit ExpectStats(std::shared_ptr<TestQueryStatisticListener> listener) : listener(std::move(listener))
    {
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::QueryStart>(::testing::_))) /// needed because not in ExpectStats
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::QueryStop>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::PipelineStart>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::PipelineStop>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::TaskExecutionStart>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::TaskExecutionComplete>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::TaskExpired>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::TaskEmit>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::QueryStopRequest>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
        EXPECT_CALL(*this->listener, onEvent(::testing::VariantWith<NES::QueryFail>(::testing::_)))
            .WillRepeatedly(::testing::Invoke([](auto) { }));
    }

    template <typename... Args>
    void expect(Args... args)
    {
        (apply(args), ...);
    }
};

/// Mock implementation for internal interfaces of the QueryEngine. These are used when verifying the behavior of internal
/// components for the QueryEngine like the RunningQueryPlan.
class QueryStatusListener final : public AbstractQueryStatusListener
{
public:
    MOCK_METHOD(bool, logSourceTermination, (QueryId, OriginId, QueryTerminationType, std::chrono::system_clock::time_point), (override));
    MOCK_METHOD(bool, logQueryFailure, (QueryId, Exception, std::chrono::system_clock::time_point), (override));
    MOCK_METHOD(bool, logQueryStatusChange, (QueryId, QueryStatus, std::chrono::system_clock::time_point), (override));
};

/// Mock implementation for internal interfaces of the QueryEngine. These are used when verifying the behavior of internal
/// components for the QueryEngine like the RunningQueryPlan.
struct TestWorkEmitter : WorkEmitter
{
    MOCK_METHOD(
        bool,
        emitWork,
        (const QueryId&,
         const std::shared_ptr<RunningQueryPlanNode>&,
         TupleBuffer,
         TaskCallback,
         PipelineExecutionContext::ContinuationPolicy),
        (override));
    MOCK_METHOD(void, emitPipelineStart, (QueryId, const std::shared_ptr<RunningQueryPlanNode>&, TaskCallback), (override));
    MOCK_METHOD(void, emitPendingPipelineStop, (QueryId, std::shared_ptr<RunningQueryPlanNode>, TaskCallback), (override));
    MOCK_METHOD(void, emitPipelineStop, (QueryId, std::unique_ptr<RunningQueryPlanNode>, TaskCallback), (override));
};

struct TestQueryLifetimeController : QueryLifetimeController
{
    MOCK_METHOD(void, initializeSourceFailure, (QueryId, OriginId, std::weak_ptr<RunningSource>, Exception), (override));
    MOCK_METHOD(void, initializeSourceStop, (QueryId, OriginId, std::weak_ptr<RunningSource>), (override));
};

template <template <typename> class FutType, typename T>
testing::AssertionResult waitForFuture(const FutType<T>& future, std::chrono::milliseconds timeout)
{
    switch (future.wait_for(timeout))
    {
        case std::future_status::deferred:
        case std::future_status::timeout:
            return testing::AssertionFailure() << "Timeout waiting for future";
        case std::future_status::ready:
            return testing::AssertionSuccess();
    }
    std::unreachable();
}

/// Controller for the TestPipelines used in the QueryEngine Tests.
/// The controller can verify that the pipeline was started and stopped as well as individual invocations.
/// The controller can be constructed to inject errors.
class TestPipelineController
{
public:
    std::atomic_size_t invocations;
    std::atomic<std::chrono::milliseconds> startDuration = std::chrono::milliseconds(0);
    std::atomic<std::chrono::milliseconds> stopDuration = std::chrono::milliseconds(0);
    std::atomic_bool failOnStart = false;
    std::atomic_bool failOnStop = false;
    std::atomic_bool blockOnStart = false;
    std::atomic<size_t> throwOnNthInvocation = -1;
    std::atomic<size_t> repeatCount = 0;
    std::atomic<size_t> repeatCountDuringStop = 0;
    /// Emits every input buffer with tuples from a callback scheduled `callbackDelay` later.
    /// Buffers without tuples, such as the end-of-stream watermark buffer, leave at once,
    /// as the pipeline stop would drop their pending callback.
    std::atomic_bool emitThroughCallback = false;
    std::atomic<std::chrono::milliseconds> callbackDelay = std::chrono::milliseconds(0);
    std::atomic_bool throwInCallback = false;
    /// When set, every callback schedules one follow-up callback without delay, which emits the buffer again.
    std::atomic_bool followUpCallback = false;
    /// When set, a callback waits for `releaseCallback` before it runs.
    std::atomic_bool blockCallback = false;
    /// When set, the first input buffer starts a chain of callbacks that schedule themselves again without delay.
    /// A second chain would keep the internal task queue from ever running empty,
    /// so the engine would never read the source's end of stream.
    std::atomic_bool rearmCallback = false;
    std::atomic_size_t scheduledCallbacks = 0;
    std::atomic_size_t executedCallbacks = 0;
    std::atomic_size_t callbacksAfterStop = 0;
    /// Time from scheduling to running of the last callback scheduled by `execute`.
    std::atomic<std::chrono::nanoseconds> callbackLatency = std::chrono::nanoseconds(0);

    std::promise<void> start;
    std::promise<void> startEntered;
    std::promise<void> stop;
    std::promise<void> destruction;
    std::promise<void> callbackScheduled;
    std::promise<void> callbackEntered;
    std::promise<void> releaseCallback;
    std::shared_future<void> startFuture = start.get_future().share();
    std::shared_future<void> startEnteredFuture = startEntered.get_future().share();
    std::shared_future<void> stopFuture = stop.get_future().share();
    std::shared_future<void> destructionFuture = destruction.get_future().share();
    std::shared_future<void> callbackScheduledFuture = callbackScheduled.get_future().share();
    std::shared_future<void> callbackEnteredFuture = callbackEntered.get_future().share();
    std::shared_future<void> releaseCallbackFuture = releaseCallback.get_future().share();
    std::binary_semaphore startGate{0};

    /// Back reference this is set during construction of a TestPipeline
    ExecutablePipelineStage* stage = nullptr;

    [[nodiscard]] testing::AssertionResult waitForStart() const { return waitForFuture(startFuture, DEFAULT_LONG_AWAIT_TIMEOUT); }

    [[nodiscard]] testing::AssertionResult waitUntilStartEntered() const
    {
        return waitForFuture(startEnteredFuture, DEFAULT_LONG_AWAIT_TIMEOUT);
    }

    void unblockStart() { startGate.release(); }

    [[nodiscard]] testing::AssertionResult waitForStop() const { return waitForFuture(stopFuture, DEFAULT_LONG_AWAIT_TIMEOUT); }

    [[nodiscard]] testing::AssertionResult waitForDestruction() const
    {
        return waitForFuture(destructionFuture, DEFAULT_LONG_AWAIT_TIMEOUT);
    }

    /// Waits until `execute` scheduled its first callback.
    [[nodiscard]] testing::AssertionResult waitForCallbackScheduled() const
    {
        return waitForFuture(callbackScheduledFuture, DEFAULT_LONG_AWAIT_TIMEOUT);
    }

    [[nodiscard]] testing::AssertionResult waitUntilCallbackEntered() const
    {
        return waitForFuture(callbackEnteredFuture, DEFAULT_LONG_AWAIT_TIMEOUT);
    }

    [[nodiscard]] testing::AssertionResult keepRunning() const
    {
        return waitForFuture(stopFuture, DEFAULT_AWAIT_TIMEOUT) ? testing::AssertionFailure() : testing::AssertionSuccess();
    }

    [[nodiscard]] testing::AssertionResult wasStarted() const { return waitForFuture(startFuture, std::chrono::milliseconds(0)); }

    [[nodiscard]] testing::AssertionResult wasStopped() const { return waitForFuture(stopFuture, std::chrono::milliseconds(0)); }

    [[nodiscard]] testing::AssertionResult wasDestroyed() const { return waitForFuture(destructionFuture, std::chrono::milliseconds(0)); }
};

struct TestPipeline final : ExecutablePipelineStage
{
    explicit TestPipeline(std::shared_ptr<TestPipelineController> controller) : controller(std::move(controller))
    {
        this->controller->stage = this;
    }

    ~TestPipeline() override
    {
        controller->stage = nullptr;
        controller->destruction.set_value();
    }

    void start(PipelineExecutionContext&) override
    {
        if (controller->blockOnStart)
        {
            controller->startEntered.set_value();
            controller->startGate.acquire();
        }
        std::this_thread::sleep_for(controller->startDuration.load());
        controller->start.set_value();
        if (controller->failOnStart)
        {
            throw Exception("I should throw here.", 9999);
        }
    }

    static void rearm(const std::shared_ptr<TestPipelineController>& controller, PipelineExecutionContext& context)
    {
        context.scheduleCallback(
            std::chrono::microseconds(0),
            [controller](PipelineExecutionContext& callbackContext)
            {
                if (controller->executedCallbacks++ == 0)
                {
                    controller->callbackEntered.set_value();
                }
                if (controller->wasStopped())
                {
                    ++controller->callbacksAfterStop;
                }
                rearm(controller, callbackContext);
            });
    }

    std::atomic_size_t stopCalled = 0;

    void stop(PipelineExecutionContext& pec) override
    {
        std::this_thread::sleep_for(controller->stopDuration.load());
        if (controller->failOnStop)
        {
            throw Exception("I should throw here.", 9999);
        }

        auto stopCalls = stopCalled.fetch_add(1);
        auto repeatsDuringStop = controller->repeatCountDuringStop.load();
        if (stopCalls == repeatsDuringStop)
        {
            controller->stop.set_value();
        }
        else if (stopCalls > repeatsDuringStop)
        {
            controller->stop.set_exception(std::make_exception_ptr(TestException("Pipeline was terminated to often")));
        }
        else /*if (stopCalls < repeatsDuringStop)*/
        {
            pec.repeatTask(TupleBuffer(), std::chrono::milliseconds(10));
        }
    }

    void execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pipelineExecutionContext) override
    {
        if (controller->invocations.fetch_add(1) + 1 == controller->throwOnNthInvocation)
        {
            throw Exception("I should throw here.", 9999);
        }

        /// Handle repeat functionality
        const size_t maxRepeats = controller->repeatCount.load();
        if (maxRepeats > 0)
        {
            /// The repeat count is kept in the watermark field; data buffers from sources start without a watermark.
            const auto watermark = inputTupleBuffer.getWatermark().getRawValue();
            const uint64_t currentRepeatCount = watermark == Timestamp::INVALID_VALUE ? 0 : watermark;
            if (currentRepeatCount < maxRepeats)
            {
                auto copiedBuffer = deepCopyBuffer(inputTupleBuffer, *pipelineExecutionContext.getBufferManager());
                copiedBuffer.setWatermark(Timestamp(currentRepeatCount + 1));
                pipelineExecutionContext.repeatTask(copiedBuffer, std::chrono::milliseconds(10));
                return;
            }
        }

        if (controller->rearmCallback)
        {
            if (controller->scheduledCallbacks++ == 0)
            {
                rearm(controller, pipelineExecutionContext);
            }
            return;
        }

        if (controller->emitThroughCallback && inputTupleBuffer.getNumberOfTuples() > 0)
        {
            const auto isFirstCallback = controller->scheduledCallbacks++ == 0;
            pipelineExecutionContext.scheduleCallback(
                controller->callbackDelay.load(),
                [controller = controller, buffer = inputTupleBuffer, scheduledAt = std::chrono::steady_clock::now()](
                    PipelineExecutionContext& callbackContext)
                {
                    controller->callbackLatency = std::chrono::steady_clock::now() - scheduledAt;
                    ++controller->executedCallbacks;
                    if (controller->blockCallback)
                    {
                        controller->callbackEntered.set_value();
                        controller->releaseCallbackFuture.wait();
                    }
                    if (controller->throwInCallback)
                    {
                        throw Exception("There should be a throw here", 9999);
                    }
                    callbackContext.emitBuffer(buffer, PipelineExecutionContext::ContinuationPolicy::POSSIBLE);
                    if (controller->followUpCallback)
                    {
                        ++controller->scheduledCallbacks;
                        callbackContext.scheduleCallback(
                            std::chrono::microseconds(0),
                            [controller, buffer](PipelineExecutionContext& followUpContext)
                            {
                                ++controller->executedCallbacks;
                                followUpContext.emitBuffer(buffer, PipelineExecutionContext::ContinuationPolicy::POSSIBLE);
                            });
                    }
                });
            if (isFirstCallback)
            {
                controller->callbackScheduled.set_value();
            }
            return;
        }

        pipelineExecutionContext.emitBuffer(inputTupleBuffer, PipelineExecutionContext::ContinuationPolicy::POSSIBLE);
    }

    std::shared_ptr<TestPipelineController> controller;

protected:
    std::ostream& toString(std::ostream& os) const override;
};

struct TestSinkController
{
    explicit TestSinkController(ExternalBackpressureVoter backpressureVoter) : backpressureVoter(std::move(backpressureVoter)) { }

    /// Waits for *at least* `numberOfExpectedBuffers`
    testing::AssertionResult waitForNumberOfReceivedBuffersOrMore(size_t numberOfExpectedBuffers);

    void insertBuffer(TupleBuffer&& buffer);

    std::vector<TupleBuffer> takeBuffers();

    testing::AssertionResult waitForStart() const { return waitForFuture(startFuture, DEFAULT_LONG_AWAIT_TIMEOUT); }

    testing::AssertionResult waitForDestruction() const { return waitForFuture(destructionFuture, DEFAULT_LONG_AWAIT_TIMEOUT); }

    testing::AssertionResult waitForStop() const { return waitForFuture(stopFuture, DEFAULT_LONG_AWAIT_TIMEOUT); }

    [[nodiscard]] testing::AssertionResult keepRunning() const
    {
        return waitForFuture(stopFuture, DEFAULT_AWAIT_TIMEOUT) ? testing::AssertionFailure() : testing::AssertionSuccess();
    }

    testing::AssertionResult wasStopped() const { return waitForFuture(stopFuture, std::chrono::milliseconds(0)); }

    testing::AssertionResult wasStarted() const { return waitForFuture(startFuture, std::chrono::milliseconds(0)); }

    testing::AssertionResult wasDestroyed() const { return waitForFuture(destructionFuture, std::chrono::milliseconds(0)); }

    std::atomic<size_t> invocations = 0;
    std::atomic<size_t> repeatCount = 0;
    std::atomic<size_t> repeatCountDuringStop = 0;

    ExternalBackpressureVoter backpressureVoter;

private:
    folly::Synchronized<std::vector<TupleBuffer>, std::mutex> receivedBuffers;
    std::condition_variable receivedBufferTrigger;
    std::promise<void> start;
    std::promise<void> stop;
    std::promise<void> destruction;
    std::shared_future<void> startFuture = start.get_future().share();
    std::shared_future<void> stopFuture = stop.get_future().share();
    std::shared_future<void> destructionFuture = destruction.get_future().share();
    friend class TestSink;
};

class TestSink final : public ExecutablePipelineStage
{
public:
    void start(PipelineExecutionContext&) override { controller->start.set_value(); }

    void execute(const TupleBuffer& inputBuffer, PipelineExecutionContext& pipelineExecutionContext) override
    {
        controller->insertBuffer(deepCopyBuffer(inputBuffer, *bufferProvider));

        /// Handle repeat functionality
        const size_t maxRepeats = controller->repeatCount.load();
        if (maxRepeats > 0)
        {
            /// The repeat count is kept in the watermark field; data buffers from sources start without a watermark.
            const auto watermark = inputBuffer.getWatermark().getRawValue();
            const uint64_t currentRepeatCount = watermark == Timestamp::INVALID_VALUE ? 0 : watermark;
            if (currentRepeatCount < maxRepeats)
            {
                auto copiedBuffer = deepCopyBuffer(inputBuffer, *bufferProvider);
                copiedBuffer.setWatermark(Timestamp(currentRepeatCount + 1));
                pipelineExecutionContext.repeatTask(copiedBuffer, std::chrono::milliseconds(10));
            }
        }
    }

    std::atomic_size_t stopCalled = 0;

    void stop(PipelineExecutionContext& pec) override
    {
        auto stopCalls = stopCalled.fetch_add(1);
        auto repeatsDuringStop = controller->repeatCountDuringStop.load();
        if (stopCalls == repeatsDuringStop)
        {
            controller->stop.set_value();
        }
        else if (stopCalls > repeatsDuringStop)
        {
            controller->stop.set_exception(std::make_exception_ptr(TestException("Pipeline was terminated to often")));
        }
        else /*if (stopCalls < repeatsDuringStop)*/
        {
            pec.repeatTask(TupleBuffer(), std::chrono::milliseconds(10));
        }
    }

    TestSink(std::shared_ptr<AbstractBufferProvider> bufferProvider, std::shared_ptr<TestSinkController> controller)
        : bufferProvider(std::move(bufferProvider)), controller(std::move(controller))
    {
    }

    ~TestSink() override { controller->destruction.set_value(); }

    TestSink(const TestSink& other) = delete;
    TestSink(TestSink&& other) noexcept = delete;
    TestSink& operator=(const TestSink& other) = delete;
    TestSink& operator=(TestSink&& other) noexcept = delete;

protected:
    std::ostream& toString(std::ostream& os) const override;

private:
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    std::shared_ptr<TestSinkController> controller;
};

std::tuple<std::shared_ptr<ExecutablePipeline>, std::shared_ptr<TestSinkController>>
createSinkPipeline(PipelineId id, ExternalBackpressureVoter backpressureVoter, std::shared_ptr<AbstractBufferProvider> bm);

std::tuple<std::shared_ptr<ExecutablePipeline>, std::shared_ptr<TestPipelineController>>
createPipeline(PipelineId id, const std::vector<std::shared_ptr<ExecutablePipeline>>& successors);

struct QueryPlanBuilder
{
    using identifier_t = size_t;

    struct SourceDescriptor
    {
        OriginId sourceId = INVALID<OriginId>;
    };

    struct PipelineDescriptor
    {
        PipelineId pipelineId = INVALID<PipelineId>;
    };

    struct SinkDescriptor
    {
        PipelineId pipelineId = INVALID<PipelineId>;
    };

    using QueryComponentDescriptor = std::variant<SourceDescriptor, SinkDescriptor, PipelineDescriptor>;

    identifier_t addPipeline(const std::vector<identifier_t>& predecssors);

    identifier_t addSource();

    identifier_t addSink(const std::vector<identifier_t>& predecessors);

    struct TestPlanCtrl
    {
        std::unique_ptr<ExecutableQueryPlan> query;
        std::unordered_map<identifier_t, OriginId> sourceIds;
        std::unordered_map<identifier_t, PipelineId> pipelineIds;

        std::unordered_map<identifier_t, std::shared_ptr<TestSourceControl>> sourceCtrls;
        std::unordered_map<identifier_t, std::shared_ptr<TestSinkController>> sinkCtrls;
        std::unordered_map<identifier_t, std::shared_ptr<TestPipelineController>> pipelineCtrls;
        std::unordered_map<identifier_t, ExecutablePipelineStage*> stages;
    };

    TestPlanCtrl build(QueryId queryId, std::shared_ptr<BufferManager> bm) &&;

    QueryPlanBuilder(identifier_t nextIdentifier, PipelineId::Underlying pipelineIdCounter, OriginId::Underlying originIdCounter);

    identifier_t nextIdentifier;
    PipelineId::Underlying pipelineIdCounter = PipelineId::INITIAL;
    OriginId::Underlying originIdCounter = OriginId::INITIAL;

private:
    std::unordered_map<identifier_t, std::vector<identifier_t>> forwardRelations;
    std::unordered_map<identifier_t, std::vector<identifier_t>> backwardRelations;
    std::unordered_map<identifier_t, QueryComponentDescriptor> objects;
};

struct TestingHarness
{
    explicit TestingHarness(size_t numberOfThreads, size_t numberOfBuffers);
    explicit TestingHarness();

    std::shared_ptr<BufferManager> bm = BufferManager::create(
        TOTAL_MEMORY_IN_BYTES,
        UNPOOLED_MEMORY_FRACTION,
        BUFFER_ALIGNMENT,
        POOLED_BUFFER_SIZE,
        std::make_shared<NesDefaultMemoryAllocator>());
    std::shared_ptr<TestQueryStatisticListener> statListener = std::make_shared<TestQueryStatisticListener>();
    ExpectStats stats{statListener};
    std::shared_ptr<QueryStatusListener> status = std::make_shared<QueryStatusListener>();
    std::unique_ptr<QueryEngine> qm;
    size_t numberOfThreads;

    std::vector<QueryId> queryIds;
    OriginId::Underlying lastOriginIdCounter = INITIAL<OriginId>.getRawValue();
    PipelineId::Underlying lastPipelineIdCounter = INITIAL<PipelineId>.getRawValue();
    QueryId::Underlying lastQueryIdCounter = INITIAL<QueryId>.getRawValue();

    QueryPlanBuilder::identifier_t lastIdentifier = 0;
    std::unordered_map<QueryPlanBuilder::identifier_t, ExecutablePipelineStage*> stages;
    std::unordered_map<QueryPlanBuilder::identifier_t, std::shared_ptr<TestSourceControl>> sourceControls;
    std::unordered_map<QueryPlanBuilder::identifier_t, std::shared_ptr<TestSinkController>> sinkControls;
    std::unordered_map<QueryPlanBuilder::identifier_t, std::shared_ptr<TestPipelineController>> pipelineControls;
    std::unordered_map<QueryId, std::unique_ptr<std::promise<void>>> queryTermination;
    std::unordered_map<QueryId, std::shared_future<void>> queryTerminationFutures;
    std::unordered_map<QueryId, std::unique_ptr<std::promise<void>>> queryRunning;
    std::unordered_map<QueryId, std::shared_future<void>> queryRunningFutures;
    std::unordered_map<std::shared_ptr<SourceDescriptor>, std::unique_ptr<SourceHandle>> unusedSources;

    std::unordered_map<QueryPlanBuilder::identifier_t, OriginId> sourceIds;
    std::unordered_map<QueryPlanBuilder::identifier_t, PipelineId> pipelineIds;

    /// Constructs a new builder to create a new query. Once building the query plan is done it is submitted to the `addNewQuery` method.
    /// The Identifier returned by add{Source,Sink,Pipeline} are used to index into the corresponding controller maps.
    /// ```c++
    ///   TestingHarness test;
    ///   auto builder = test.buildNewQuery();
    ///   auto source = builder.addSource();
    ///   auto sourceCtrl = test.sourceControls[source]; /// get controller for source
    ///   auto sink = builder.addSink({source});
    ///   auto query = test.addNewQuery(std::move(builder));
    /// ```
    QueryPlanBuilder buildNewQuery() const;
    std::unique_ptr<ExecutableQueryPlan> addNewQuery(QueryPlanBuilder&& builder);

    /// List of status events to be emitted by a query with QueryId `id`
    void expectQueryStatusEvents(const QueryId& id, std::initializer_list<QueryStatus> states);

    /// Expects a source for a given query to be terminated (gracefully or due to a failure)
    void expectSourceTermination(QueryId id, QueryPlanBuilder::identifier_t source, QueryTerminationType type);

    /// Returns the QueryId assigned to the Nth query added via addNewQuery (0-indexed).
    [[nodiscard]] QueryId queryId(size_t index) const { return queryIds.at(index); }

    /// Starts the query engine and initializes internal futures used to track query termination events.
    /// All expected query runtime events should be declared beforehand
    /// ```c++
    ///  test.expectQueryStatusEvents(test.queryId(0), {QueryStatus::Running});
    ///  test.start();
    /// ```
    void start();

    /// Inserts a new Query into the Query Engine. Requires `start` to be called beforehand.
    void startQuery(std::unique_ptr<ExecutableQueryPlan> query) const;
    /// Stops a Query. Requires `start` to be called beforehand.
    void stopQuery(QueryId id) const;

    /// Shuts the query engine down by calling its destructor
    void stop();
    testing::AssertionResult waitForQepTermination(QueryId id, std::chrono::milliseconds timeout) const;
    testing::AssertionResult waitForQepRunning(QueryId id, std::chrono::milliseconds timeout);
};

/// Data Generator used within the QueryEngineTest
/// Data Generator inserts data into the test queues which would be cumbersome to do manually. The DataGenerator runs on a different
/// thread and injects EndOfStream into all sources once stopped.
/// Different Policies can be used to inject failures into specific sources.
struct NeverFailPolicy
{
    std::optional<size_t> operator()() const { return std::nullopt; }
};

template <size_t FailAfterNElements, size_t SourceToFail>
struct FailAfter
{
    size_t next = 0;

    std::optional<size_t> operator()()
    {
        if (next++ == FailAfterNElements)
        {
            return {SourceToFail};
        }
        return {};
    }
};

template <typename FailPolicy = NeverFailPolicy>
struct DataThread
{
    constexpr static auto DEFAULT_DATA_GENERATOR_INTERVAL = std::chrono::milliseconds(10);
    constexpr static size_t SEED = 0xDEADBEEF;

    void operator()(const std::stop_token& stopToken)
    {
        size_t identifier = 0;
        std::mt19937 rng(SEED);
        std::uniform_int_distribution<int> gen(0, sources.size() - 1); /// uniform, unbiased
        std::unordered_set<size_t> failedSources;
        std::unordered_set<size_t> stoppedSources;
        FailPolicy failPolicy{};

        while (!stopToken.stop_requested())
        {
            if (auto source = failPolicy())
            {
                ASSERT_TRUE(sources[*source]->injectError("Error"));
                failedSources.insert(*source);
            }
            else
            {
                auto sourceId = gen(rng);
                if (!failedSources.contains(sourceId) && !stoppedSources.contains(sourceId))
                {
                    if (!sources[sourceId]->injectData(identifiableData(identifier++), NUMBER_OF_TUPLES_PER_BUFFER))
                    {
                        stoppedSources.insert(sourceId);
                    }
                }
                std::this_thread::sleep_for(DEFAULT_DATA_GENERATOR_INTERVAL);
            }
        }

        for (size_t sourceId = 0; sourceId < sources.size(); ++sourceId)
        {
            if (!failedSources.contains(sourceId) && !stoppedSources.contains(sourceId))
            {
                sources[sourceId]->injectEoS();
            }
        }
    }

    explicit DataThread(std::vector<std::shared_ptr<TestSourceControl>> sources) : sources(std::move(sources)) { }

private:
    std::vector<std::shared_ptr<TestSourceControl>> sources;
    size_t failAfterBuffers = 0;
};

template <typename FailurePolicy = NeverFailPolicy>
class DataGenerator
{
    std::jthread thread;

public:
    void start(std::vector<std::shared_ptr<TestSourceControl>> sources)
    {
        thread = std::jthread(DataThread<FailurePolicy>{std::move(sources)});
    }

    void stop() { thread = std::jthread(); }
};

}
