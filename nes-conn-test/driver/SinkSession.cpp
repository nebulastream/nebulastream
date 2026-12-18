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

#include <SinkSession.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <exception>
#include <expected>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <Configuration/WorkerConfiguration.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/AbstractQueryStatusListener.hpp>
#include <OutputFormatters/OutputFormatterUtil.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/QueryTerminationType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sinks/SinkProvider.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceHandle.hpp>
#include <Util/Overloaded.hpp>
#include <BackpressureManager.hpp>
#include <Binder.hpp>
#include <BufferPool.hpp>
#include <CompiledQueryPlan.hpp>
#include <ControlChannel.hpp>
#include <ErrorHandling.hpp>
#include <ExecutableQueryPlan.hpp>
#include <QueryEngine.hpp>
#include <QueryEngineConfiguration.hpp>
#include <QueryEngineStatisticListener.hpp>
#include <QueryStatus.hpp>
#include <Reply.hpp>
#include <SessionCommand.hpp>

#include <fmt/format.h>

namespace NES::ConnTest
{
namespace
{

/// The sink is the only pipeline of the session's query.
constexpr PipelineId SINK_PIPELINE = INITIAL_PIPELINE_ID;

/// Records end with a newline, except possibly the last one.
std::vector<std::string_view> splitRecords(const std::string_view bytes)
{
    std::vector<std::string_view> records;
    std::size_t begin = 0;
    while (begin < bytes.size())
    {
        const auto newline = bytes.find('\n', begin);
        const auto end = newline == std::string_view::npos ? bytes.size() : newline + 1;
        records.push_back(bytes.substr(begin, end - begin));
        begin = end;
    }
    return records;
}

/// The batches of records that WRITE releases to the session's source, in order.
class BatchFeed
{
public:
    void release(std::vector<std::string> batches)
    {
        {
            const std::scoped_lock lock(mutex);
            std::ranges::move(batches, std::back_inserter(released));
        }
        changed.notify_all();
    }

    /// Waits for the next released batch, and returns nothing once the source is stopped.
    std::optional<std::string> take(const std::stop_token& stop)
    {
        std::unique_lock lock(mutex);
        if (!changed.wait(lock, stop, [this] { return !released.empty(); }))
        {
            return std::nullopt;
        }
        auto batch = std::move(released.front());
        released.pop_front();
        return batch;
    }

private:
    std::mutex mutex;
    std::condition_variable_any changed;
    std::deque<std::string> released;
};

/// The source of the session's query, which reads the batches that WRITE releases.
/// The engine runs it in a source thread, so the sink's backpressure holds it back as it holds back any source.
class FeedSource final : public Source
{
public:
    explicit FeedSource(std::shared_ptr<BatchFeed> feed) : feed(std::move(feed)) { }

    /// Lays out the batch with the output formatter's own function, so the sink gets the buffers that a query's formatter emits.
    /// The main buffer is filled completely, and the rest continues in child buffers from the pool.
    /// The formatter writes one value at a time, and writing the batch at once gives the same layout,
    /// because once a child exists, every later byte goes into the last child.
    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override
    {
        const auto batch = feed->take(stopToken);
        if (!batch)
        {
            return FillTupleBufferResult::eos();
        }
        const auto bytesInMainBuffer = writeValueToBuffer(
            batch->data(),
            batch->size(),
            tupleBuffer.getBufferSize(),
            &tupleBuffer,
            bufferProvider.get(),
            tupleBuffer.getAvailableMemoryArea<int8_t>().data());
        return FillTupleBufferResult::withBytes(bytesInMainBuffer);
    }

    void open(std::shared_ptr<AbstractBufferProvider> provider) override { bufferProvider = std::move(provider); }

    void close() override { }

protected:
    std::ostream& toString(std::ostream& str) const override { return str << "FeedSource"; }

private:
    std::shared_ptr<BatchFeed> feed;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
};

/// The session's query from START until STOP, so that ending it clears all of its state at once.
struct RunningQuery
{
    QueryId id;
    /// The batches that WRITE, WRITE_UNTIL_BACKPRESSURE and WRITE_EMPTY release to the query's source.
    std::shared_ptr<BatchFeed> feed = std::make_shared<BatchFeed>();
    /// The batches that WRITE has not released yet.
    /// Every START writes the session's batches from the first one again.
    std::span<const std::string> remaining;
    /// The buffers released since START, all of which the sink has taken once a WRITE or WRITE_EMPTY replies ok.
    std::uint64_t released = 0;
};

/// Follows the session's query through the engine's listeners, so that a step can wait until the engine has done its work.
class QueryObserver final : public AbstractQueryStatusListener, public QueryEngineStatisticListener
{
public:
    struct State
    {
        std::optional<QueryStatus> status;
        std::optional<Exception> failure;
        /// Every released buffer ends in one sink task that completes without a repeat, so the difference reaches the released count
        /// once the sink has taken them all.
        /// The engine reports a task's repeat before its completion, so the repeats can be ahead for a moment.
        std::uint64_t completedTasks = 0;
        std::uint64_t repeatedTasks = 0;
        /// How many sink tasks ended while the sink applied backpressure.
        std::uint64_t blockedTaskEnds = 0;

        [[nodiscard]] std::uint64_t takenBuffers() const { return completedTasks - std::min(completedTasks, repeatedTasks); }
    };

    /// Clears the state for a new query, after which the late events of the previous query are ignored.
    /// Nothing but the sink may block `source`, because a blocked source counts as backpressure of the sink.
    void reset(const QueryId& queryId, BackpressureListener source)
    {
        const std::scoped_lock lock(mutex);
        tracked = Tracked{.query = queryId, .source = std::move(source)};
        state = State{};
    }

    State current()
    {
        const std::scoped_lock lock(mutex);
        return state;
    }

    /// Waits until the condition is met or the query has failed, at most until the deadline, and returns the state either way.
    template <typename Condition>
    State waitUntil(const std::chrono::steady_clock::time_point deadline, Condition condition)
    {
        std::unique_lock lock(mutex);
        changed.wait_until(lock, deadline, [&] { return state.failure.has_value() || condition(state); });
        return state;
    }

    bool logSourceTermination(QueryId, OriginId, QueryTerminationType, std::chrono::system_clock::time_point) override { return true; }

    bool logQueryFailure(const QueryId queryId, Exception exception, std::chrono::system_clock::time_point) override
    {
        update(queryId, [&exception](State& current) { current.failure = std::move(exception); });
        return true;
    }

    bool logQueryStatusChange(const QueryId queryId, const QueryStatus status, std::chrono::system_clock::time_point) override
    {
        update(queryId, [status](State& current) { current.status = status; });
        return true;
    }

    void onEvent(Event event) override
    {
        std::visit(
            Overloaded{
                [this](const TaskEmit& emit)
                {
                    if (emit.fromPipeline == SINK_PIPELINE && emit.toPipeline == SINK_PIPELINE)
                    {
                        update(emit.queryId, [](State& current) { ++current.repeatedTasks; });
                    }
                },
                [this](const TaskExecutionComplete& complete)
                {
                    if (complete.pipelineId == SINK_PIPELINE)
                    {
                        /// A sink applies backpressure while it executes a buffer, as `BackpressureHandler` does,
                        /// and the engine reports the end of the task on its thread after the sink returned.
                        /// So asking here sees backpressure that the task applied and that still holds.
                        /// A step that asked when it wakes up could miss it, because the sink may have released it by then.
                        update(
                            complete.queryId,
                            [this](State& current)
                            {
                                ++current.completedTasks;
                                if (tracked->source.isBlocked())
                                {
                                    ++current.blockedTaskEnds;
                                }
                            });
                    }
                },
                [](const auto&) { }},
            event);
    }

private:
    struct Tracked
    {
        QueryId query;
        BackpressureListener source;
    };

    template <typename Change>
    void update(const QueryId& queryId, Change change)
    {
        {
            const std::scoped_lock lock(mutex);
            if (!tracked || queryId != tracked->query)
            {
                return;
            }
            change(state);
        }
        changed.notify_all();
    }

    std::mutex mutex;
    std::condition_variable changed;
    std::optional<Tracked> tracked;
    State state;
};

/// The state that persists across the commands of one session.
class SinkSessionState
{
public:
    explicit SinkSessionState(const SinkSessionOptions& options) : options(options) { }

    SinkSessionState(const SinkSessionState&) = delete;
    SinkSessionState& operator=(const SinkSessionState&) = delete;
    SinkSessionState(SinkSessionState&&) = delete;
    SinkSessionState& operator=(SinkSessionState&&) = delete;

    /// A session that ends without STOP destroys the engine with the query still running, which destroys the sink without stopping it,
    /// as when the worker shuts down.
    /// The runner ends a session that way after a scenario failed, because a sink that failed may not be able to stop,
    /// and in a scenario that shuts the connector down.
    ~SinkSessionState() = default;

    std::string dispatch(std::string_view line)
    {
        const auto verb = verbOf(line);
        if (verb == "BIND")
        {
            return bind();
        }
        if (verb == "LOAD")
        {
            return load();
        }
        if (verb == "START")
        {
            return start();
        }
        if (verb == "WRITE" || verb == "WRITE_UNTIL_BACKPRESSURE")
        {
            const auto count = argOf(line);
            if (!count)
            {
                return errorReply(harnessErrorInfo("write", "HarnessProtocol", fmt::format("{} needs <n_buffers>: {}", verb, line)));
            }
            return verb == "WRITE" ? write(*count) : writeUntilBackpressure(*count);
        }
        if (verb == "WRITE_EMPTY")
        {
            return writeEmpty();
        }
        if (verb == "STOP")
        {
            return stop();
        }
        return errorReply(harnessErrorInfo("dispatch", "HarnessProtocol", fmt::format("unknown command: {}", line)));
    }

    /// A step timed out, and an engine thread may still be in the sink.
    [[nodiscard]] bool isStuck() const { return stuck; }

    /// Nothing that the stuck engine thread uses can be torn down safely, so the harness exits without unwinding.
    [[noreturn]] static void exitStuck()
    {
        std::cerr << "conntest-harness: the sink did not finish a step within the step timeout, exiting\n";
        std::_Exit(STUCK_EXIT_CODE);
    }

private:
    /// Binds at the first BIND only, so a repeated BIND or a later LOAD returns the same descriptor or the same error.
    std::string bind()
    {
        if (!bound)
        {
            bound.emplace(bindConfig());
        }
        if (!*bound)
        {
            return errorReply(bound->error());
        }
        /// The config's CREATE SINK statement binds to a named sink, whose schema holds the declared columns in order.
        const auto* named = std::get_if<NamedSinkDescriptor>(&(*bound)->getUnderlying());
        INVARIANT(named != nullptr, "a CREATE SINK statement binds to a named sink");
        return bindReply(*named->getSchema());
    }

    [[nodiscard]] std::expected<SinkDescriptor, ErrorInfo> bindConfig() const
    {
        const auto sql = slurpFile(options.configFile);
        if (!sql)
        {
            return std::unexpected{
                harnessErrorInfo("bind", "HarnessIO", fmt::format("cannot read config file: {}", options.configFile.string()))};
        }
        return bindSinkStatements(*sql);
    }

    /// Every START runs a new query in the engine, with a new sink from the once-bound descriptor and the session's source.
    std::string start()
    {
        /// The runner sends BIND and LOAD first, so a START before them means that the runner skipped a step.
        /// LOAD makes the engine only after a BIND that succeeded, so a session with an engine has its descriptor.
        if (!engine || !bound || !*bound)
        {
            return errorReply(harnessErrorInfo("start", "HarnessProtocol", "START before LOAD"));
        }
        if (query)
        {
            return errorReply(harnessErrorInfo("start", "HarnessProtocol", "START while the sink is started"));
        }
        const auto& descriptor = **bound;
        const auto& running = query.emplace(RunningQuery{.id = QueryId{nextQueryId++}, .remaining = batches});
        try
        {
            /// The sink creates its voter in `start`, and its hard vote blocks the feed source.
            /// The plan has no operator that votes, so nothing else blocks it.
            const auto backpressure = std::make_shared<const BackpressureManager>(std::vector{INITIAL_ORIGIN_ID}, OriginMaps{});
            observer->reset(running.id, backpressure->getListener(INITIAL_ORIGIN_ID));
            auto sink = ExecutablePipeline::create(SINK_PIPELINE, NES::lower(descriptor), {});
            std::vector<ExecutableQueryPlan::SourceWithSuccessor> sources;
            sources.emplace_back(
                std::make_unique<SourceHandle>(
                    backpressure->getListener(INITIAL_ORIGIN_ID),
                    INITIAL_ORIGIN_ID,
                    SourceRuntimeConfiguration{workerDefaults.defaultMaxInflightBuffers},
                    pool,
                    std::make_unique<FeedSource>(running.feed)),
                std::vector<std::weak_ptr<ExecutablePipeline>>{sink});
            engine->start(std::make_unique<ExecutableQueryPlan>(running.id, std::vector{sink}, std::move(sources), backpressure));
        }
        catch (const Exception& ex)
        {
            query.reset();
            return errorReply(connectorErrorInfo("start", ex));
        }
        catch (const std::exception& ex)
        {
            query.reset();
            return errorReply(harnessErrorInfo("start", "HarnessIO", ex.what()));
        }
        if (auto error = awaitStep("start", [](const QueryObserver::State& state) { return state.status == QueryStatus::Running; }))
        {
            query.reset();
            return errorReply(*error);
        }
        return okReply("start");
    }

    /// The runner writes the input after BIND, so LOAD reads it and packs it into the batches that every START writes.
    /// LOAD also makes the pool and the engine, because the pool's size depends on the batches.
    std::string load()
    {
        if (!bound)
        {
            return errorReply(harnessErrorInfo("load", "HarnessProtocol", "LOAD before BIND"));
        }
        if (!*bound)
        {
            return errorReply(bound->error());
        }
        if (engine)
        {
            return errorReply(harnessErrorInfo("load", "HarnessProtocol", "LOAD after the input was loaded"));
        }
        if (auto inputError = readInput())
        {
            return errorReply(*inputError);
        }
        if (auto engineError = makeEngine())
        {
            return errorReply(*engineError);
        }
        return loadReply(batches.size());
    }

    /// Without an input path, the session has no batches.
    std::optional<ErrorInfo> readInput()
    {
        batches.clear();
        if (!options.inputPath)
        {
            return std::nullopt;
        }
        const auto bytes = slurpFile(*options.inputPath);
        if (!bytes)
        {
            return harnessErrorInfo("load", "HarnessIO", fmt::format("cannot read input file: {}", options.inputPath->string()));
        }
        packRecords(splitRecords(*bytes));
        return std::nullopt;
    }

    std::optional<ErrorInfo> makeEngine()
    {
        try
        {
            /// A worker's pool is far larger than one test's data, so the source never waits for a buffer that the sink still holds.
            /// A batch takes its main buffer and a child for each further buffer size of bytes.
            /// One more buffer is for the buffer without tuples of a WRITE_EMPTY.
            /// An input that needs more buffers than the pool can count fails here, as a harness error of LOAD.
            const std::size_t bufferSize = options.bufferSize.getRawValue();
            std::size_t bufferCount = 0;
            for (const auto& batch : batches)
            {
                bufferCount += (batch.size() + bufferSize - 1) / bufferSize;
            }
            pool = makeBufferPool(options.bufferSize, BufferCount{bufferCount + 1});
            engine = std::make_unique<QueryEngine>(
                QueryEngineConfiguration{options.threads.getRawValue(), workerDefaults.queryEngine.admissionQueueSize},
                observer,
                observer,
                pool,
                Host("conntest-harness"));
        }
        catch (const std::exception& ex)
        {
            return harnessErrorInfo("load", "HarnessIO", ex.what());
        }
        return std::nullopt;
    }

    /// Packs the records as a query's emit operator does, which writes records into a buffer until its main buffer is full.
    /// The record that crosses the end of the main buffer continues in a child buffer, so no record is split between two buffers.
    /// With 4096-byte buffers and records of 1000 bytes, a batch holds five records, of which the fifth puts 904 bytes into a child.
    void packRecords(const std::vector<std::string_view>& records)
    {
        std::string batch;
        for (const auto record : records)
        {
            if (batch.size() >= options.bufferSize.getRawValue())
            {
                batches.push_back(std::exchange(batch, {}));
            }
            batch.append(record);
        }
        if (!batch.empty())
        {
            batches.push_back(std::move(batch));
        }
    }

    /// Releases the next batches that LOAD made, or as many as are left.
    std::string write(const std::uint64_t numberOfBuffers)
    {
        if (!query)
        {
            return errorReply(harnessErrorInfo("write", "HarnessProtocol", "WRITE without a started sink"));
        }
        return releaseAndAwait(*query, "write", nextBatches(*query, numberOfBuffers));
    }

    /// Releases a batch without bytes, for which the engine passes the sink a buffer without tuples.
    std::string writeEmpty()
    {
        if (!query)
        {
            return errorReply(harnessErrorInfo("write_empty", "HarnessProtocol", "WRITE_EMPTY without a started sink"));
        }
        return releaseAndAwait(*query, "write_empty", {std::string{}});
    }

    /// Releases the batches and waits until the sink has taken every buffer released since START.
    /// Replies with an error if the query fails or the step times out.
    std::string releaseAndAwait(RunningQuery& running, const std::string_view phase, std::vector<std::string> step)
    {
        const auto released = release(running, std::move(step));
        if (auto error = awaitStep(phase, [released](const QueryObserver::State& state) { return state.takenBuffers() >= released; }))
        {
            return errorReply(*error);
        }
        return okReply(phase);
    }

    /// Releases the next batches as WRITE does, but returns as soon as a sink task ends while the sink applies backpressure.
    /// So a scenario can check that a sink pushes back on a backend that reads nothing, without measuring time.
    /// The reply says whether one did; none did if the sink took every released buffer first.
    /// A sink that applies backpressure from a thread of its own may leave the step waiting until it times out.
    std::string writeUntilBackpressure(const std::uint64_t numberOfBuffers)
    {
        if (!query)
        {
            return errorReply(harnessErrorInfo("write", "HarnessProtocol", "WRITE_UNTIL_BACKPRESSURE without a started sink"));
        }
        const auto blockedBefore = observer->current().blockedTaskEnds;
        const auto released = release(*query, nextBatches(*query, numberOfBuffers));
        const auto applied = [blockedBefore](const QueryObserver::State& state) { return state.blockedTaskEnds > blockedBefore; };
        if (auto error = awaitStep(
                "write",
                [&applied, released](const QueryObserver::State& state) { return applied(state) || state.takenBuffers() >= released; }))
        {
            return errorReply(*error);
        }
        return writeUntilBackpressureReply(applied(observer->current()));
    }

    /// Takes the next batches that LOAD made, or as many as are left.
    static std::vector<std::string> nextBatches(RunningQuery& running, const std::uint64_t numberOfBuffers)
    {
        const auto step = running.remaining.first(std::min<std::size_t>(numberOfBuffers, running.remaining.size()));
        running.remaining = running.remaining.subspan(step.size());
        return {step.begin(), step.end()};
    }

    /// Releases the batches to the query's source, and returns how many buffers it got since START.
    static std::uint64_t release(RunningQuery& running, std::vector<std::string> step)
    {
        running.released += step.size();
        running.feed->release(std::move(step));
        return running.released;
    }

    /// Stops the query as a user does, which drops the buffers of a WRITE that has not returned.
    std::string stop()
    {
        if (!query)
        {
            return errorReply(harnessErrorInfo("stop", "HarnessProtocol", "STOP without a started sink"));
        }
        engine->stop(query->id);
        auto error = awaitStep("stop", [](const QueryObserver::State& state) { return state.status == QueryStatus::Stopped; });
        query.reset();
        if (error)
        {
            return errorReply(*error);
        }
        return okReply("stop");
    }

    /// Waits until the engine has done the step's work, within the step timeout.
    /// A failed query fails the step with the sink's error, which the engine reports unchanged.
    template <typename Done>
    std::optional<ErrorInfo> awaitStep(const std::string_view phase, Done done)
    {
        const auto state = observer->waitUntil(std::chrono::steady_clock::now() + STEP_TIMEOUT, done);
        if (state.failure)
        {
            return connectorErrorInfo(phase, *state.failure);
        }
        if (!done(state))
        {
            stuck = true;
            return harnessErrorInfo(phase, "StepTimeout", fmt::format("{} timed out after {} ms", phase, STEP_TIMEOUT.count()));
        }
        return std::nullopt;
    }

    /// NOLINTNEXTLINE(cppcoreguidelines-avoid-const-or-ref-data-members): non-owning view into runSinkSession's options; the state's lifetime is strictly contained by the loop's.
    const SinkSessionOptions& options;
    /// A worker's defaults for what a configuration of the engine and a source can set.
    WorkerConfiguration workerDefaults = defaultConfiguration<WorkerConfiguration>();
    std::optional<std::expected<SinkDescriptor, ErrorInfo>> bound;
    /// The batches that LOAD made from the input.
    std::vector<std::string> batches;
    std::shared_ptr<QueryObserver> observer = std::make_shared<QueryObserver>();
    std::shared_ptr<BufferManager> pool;
    std::optional<RunningQuery> query;
    QueryId::Underlying nextQueryId = INITIAL<QueryId>.getRawValue();
    /// Set once a step timed out.
    bool stuck = false;
    /// Declared last, so that the engine stops its threads before the members that they use are destroyed.
    std::unique_ptr<QueryEngine> engine;
};

}

bool runSinkSession(const SinkSessionOptions& options, ControlChannel& channel)
{
    SinkSessionState state(options);
    while (true)
    {
        const auto line = channel.readLine();
        if (!line)
        {
            return true;
        }
        if (line->empty())
        {
            continue; /// Blank keep-alive line.
        }
        const bool written = channel.writeLine(state.dispatch(*line));
        /// The reply says which step timed out, and no later command may use what the stuck engine thread still uses.
        if (state.isStuck())
        {
            SinkSessionState::exitStuck();
        }
        if (!written)
        {
            return false;
        }
    }
}

}
