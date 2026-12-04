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

/// Backend-independent engine events for performance analysis. An event type is a trivially copyable struct of the fields it records,
/// with a `name` and a `category`. Spans are recorded live with begin() and end() on the thread they happen on; instants are points
/// in time. Recording an event only copies the struct; the backends describe the types once, at startup.
///
/// Backends are chosen at build time with -DNES_EVENT_TRACE_BACKENDS (default: "ring"; empty: all macros compile to nothing):
///  - ring: per-thread ring buffers drained into `<prefix>.<pid>.bin`, a self-describing format read by latency-trace
///          (https://github.com/ls-1801/nes-latency-trace, also as a web app). The files are created when recording first turns on;
///          the prefix comes from setFilePrefix() (worker configuration `worker.event_trace.prefix`).
///  - itt:  Intel ITT tasks, markers and counters with the fields as task metadata, shown by VTune when it is attached.
/// Recording is off until it is turned on (setRecording(), the worker configuration `worker.event_trace`, nes-cli trace on [query]);
/// while it is off, an event costs one load of a flag that no core writes. setQueryFilter() restricts per-buffer events to some
/// queries. The filter sets the initial state of a query, which can be changed while it runs (nes-cli trace on|off <query>).

#ifdef NES_EVENT_TRACE_ENABLED

    #include <atomic>
    #include <chrono>
    #include <cstddef>
    #include <cstdint>
    #include <functional>
    #include <string>
    #include <string_view>
    #include <tuple>
    #include <type_traits>

namespace NES::EventTrace
{

/// Whether a span is useful work or waiting, so the report and VTune can separate the two.
enum class Category : uint8_t
{
    Work = 0,
    Wait = 1,
    Other = 2,
};

enum class Kind : uint8_t
{
    Begin = 0,
    End = 1,
    Instant = 2,
};

/// Identifies a tuple buffer.
struct Key
{
    uint64_t origin = 0;
    uint64_t seq = 0;
    uint64_t chunk = 0;
};

template <typename Buffer>
Key keyOf(const Buffer& buffer)
{
    return {
        .origin = buffer.getOriginId().getRawValue(),
        .seq = buffer.getSequenceNumber().getRawValue(),
        .chunk = buffer.getChunkNumber().getRawValue()};
}

/// Identifies a network channel in events, because buffers of different queries can have the same key. FNV-1a of the channel id,
/// never 0; latency-trace computes the same from the channel ids in the plan.
constexpr uint64_t FNV_OFFSET_BASIS = 0xcbf29ce484222325ULL;
constexpr uint64_t FNV_PRIME = 0x100000001b3ULL;

constexpr uint64_t channelTag(std::string_view channelId) noexcept
{
    uint64_t hash = FNV_OFFSET_BASIS;
    for (const char character : channelId)
    {
        hash = (hash ^ static_cast<uint8_t>(character)) * FNV_PRIME;
    }
    return hash == 0 ? 1 : hash;
}

/// Identifies a query in the statistic events below: the same hash of its printed QueryId. The worker writes
/// `query-id <tag> <QueryId>` into the plan for each query, so scripts can name it.
constexpr uint64_t queryTag(std::string_view printedQueryId) noexcept
{
    return channelTag(printedQueryId);
}

/// Nanoseconds on the steady clock. All event times use it.
inline uint64_t now() noexcept
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

/// The steady-clock time of a time that a library reports in nanoseconds of the system clock.
inline uint64_t fromSystemTime(const uint64_t systemNanoseconds) noexcept
{
    const auto systemNow
        = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
    return now() - (static_cast<uint64_t>(systemNow) - systemNanoseconds);
}

/// Event types. Fields are Key, uint64_t or int64_t. A span records the struct at its begin and at its end, so fields that are only
/// known at the end are 0 in the begin record.

/// Source thread: waiting for the backpressure signal, for an empty buffer, and filling the buffer until it is handed to the engine.
struct SourceBackpressure
{
    static constexpr std::string_view name = "source backpressure";
    static constexpr Category category = Category::Wait;
};

struct SourceBufferWait
{
    static constexpr std::string_view name = "source buffer wait";
    static constexpr Category category = Category::Wait;
};

/// `firstData` is when the source got the first data of the buffer, or 0 if the source does not report it. `arrived` is when that
/// data reached the host before the source got it, as reported by a driver or the kernel, or 0.
struct SourceFill
{
    static constexpr std::string_view name = "source fill";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t pipeline = 0;
    uint64_t firstData = 0;
    uint64_t arrived = 0;
};

/// Source thread: waiting for a free in-flight slot of the source before it hands the buffer `key` to `pipeline`.
struct SourceInFlightWait
{
    static constexpr std::string_view name = "source in-flight wait";
    static constexpr Category category = Category::Wait;
    Key key;
    uint64_t pipeline = 0;
};

/// From emitWork entry until the task is in the task queue.
struct Enqueue
{
    static constexpr std::string_view name = "enqueue";
    static constexpr Category category = Category::Wait;
    Key key;
    uint64_t pipeline = 0;
};

/// A worker thread preparing the task of the buffer `key` after it took the task from the task queue, until `pipeline` executes it.
struct Dispatch
{
    static constexpr std::string_view name = "dispatch";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t pipeline = 0;
};

/// A pipeline executing a task with the input buffer `key`.
struct Exec
{
    static constexpr std::string_view name = "exec";
    static constexpr Category category = Category::Work;
    Key key;
    uint64_t pipeline = 0;
    uint64_t tuples = 0;
};

/// A worker thread waiting for its next task. Belongs to no buffer or query, so it is recorded for every worker.
struct TaskQueueWait
{
    static constexpr std::string_view name = "task queue wait";
    static constexpr Category category = Category::Wait;
};

/// `pipeline` produced the buffer `output` while processing the buffer `input`.
struct Emit
{
    static constexpr std::string_view name = "emit";
    static constexpr Category category = Category::Other;
    Key output;
    Key input;
    uint64_t pipeline = 0;
};

/// A buffer handed to the network layer of the channel with the tag `channel`, see channelTag().
struct NetSend
{
    static constexpr std::string_view name = "net send";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

/// A network source received the buffer `key` at `received` and hands it to `pipeline`.
struct NetRecv
{
    static constexpr std::string_view name = "net recv";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t pipeline = 0;
    uint64_t received = 0;
};

/// Steps of a buffer through the network layer of the channel `channel` between NetSend and NetRecv, recorded by the Rust network
/// crate for traced buffers. Sender: taken from the channel's software queue, serialized for the socket, acknowledged by the receiver.
/// Receiver: decoded from the socket, put into the queue the network source reads.
struct NetDequeue
{
    static constexpr std::string_view name = "net dequeue";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

struct NetEncoded
{
    static constexpr std::string_view name = "net encoded";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

struct NetAcked
{
    static constexpr std::string_view name = "net acked";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

struct NetDecoded
{
    static constexpr std::string_view name = "net decoded";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

struct NetQueued
{
    static constexpr std::string_view name = "net queued";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

/// An operator that works outside the worker threads (OUT_OF_PROCESS UDFs, models on inference threads or a GPU) has a sink and a source
/// with a channel between them, whose id has the tag `channel`, see channelTag(). The buffers keep their key. The sink put the buffer
/// into the channel; `sent` is just before, as the source may take it at once.
struct HandoffSend
{
    static constexpr std::string_view name = "handoff send";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
    uint64_t sent = 0;
};

/// The source side of the operator took the buffer out of the channel.
struct HandoffTake
{
    static constexpr std::string_view name = "handoff take";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
};

/// The answer to a batch (UDF process) or a row (model) of the buffer was taken from `lane`, the number of the process, inference thread
/// or call slot. The call was handed over at `submitted` and worked on from `began` to `ended`, or 0 if unknown.
struct HandoffCall
{
    static constexpr std::string_view name = "handoff call";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t channel = 0;
    uint64_t lane = 0;
    uint64_t submitted = 0;
    uint64_t began = 0;
    uint64_t ended = 0;
};

/// The source of the operator hands the buffer, complete since `finished`, to `pipeline`.
struct HandoffReturn
{
    static constexpr std::string_view name = "handoff return";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t pipeline = 0;
    uint64_t finished = 0;
};

/// What the task with the input buffer `key` spent on IN_PROCESS UDFs since it began: `calls` of rows or batches, `waited` ns for the
/// interpreter (the GIL) and `ran` ns in it. Recorded before each emit and at the end of the task, as one event per call would cost
/// more than a cheap UDF.
struct UdfCalls
{
    static constexpr std::string_view name = "udf calls";
    static constexpr Category category = Category::Other;
    Key key;
    uint64_t pipeline = 0;
    uint64_t calls = 0;
    uint64_t waited = 0;
    uint64_t ran = 0;
};

/// Statistic events of the worker and the query engine, recorded for every query, traced or not. They are what the statistic
/// listener sees (see QueryEngineStatisticListener.hpp and SystemEventListener.hpp). `query` is queryTag() of the QueryId and
/// `thread` the WorkerThreadId of the event.
struct SystemSubmitQuery
{
    static constexpr std::string_view name = "system submit query";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
};

struct SystemStartQuery
{
    static constexpr std::string_view name = "system start query";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
};

struct SystemStopQuery
{
    static constexpr std::string_view name = "system stop query";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
};

struct QueryStarted
{
    static constexpr std::string_view name = "query start";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t thread = 0;
};

struct QueryStopRequested
{
    static constexpr std::string_view name = "query stop request";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t thread = 0;
};

/// `failed` is 1 if the query failed, 0 if it stopped.
struct QueryStopped
{
    static constexpr std::string_view name = "query stop";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t thread = 0;
    uint64_t failed = 0;
};

struct PipelineStarted
{
    static constexpr std::string_view name = "pipeline start";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t pipeline = 0;
    uint64_t thread = 0;
};

struct PipelineStopped
{
    static constexpr std::string_view name = "pipeline stop";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t pipeline = 0;
    uint64_t thread = 0;
};

struct TaskStarted
{
    static constexpr std::string_view name = "task start";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t pipeline = 0;
    uint64_t task = 0;
    uint64_t tuples = 0;
    uint64_t thread = 0;
};

struct TaskCompleted
{
    static constexpr std::string_view name = "task complete";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t pipeline = 0;
    uint64_t task = 0;
    uint64_t thread = 0;
};

struct TaskEmitted
{
    static constexpr std::string_view name = "task emit";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t fromPipeline = 0;
    uint64_t toPipeline = 0;
    uint64_t task = 0;
    uint64_t tuples = 0;
    uint64_t thread = 0;
};

struct TaskExpired
{
    static constexpr std::string_view name = "task expired";
    static constexpr Category category = Category::Other;
    uint64_t query = 0;
    uint64_t pipeline = 0;
    uint64_t task = 0;
    uint64_t thread = 0;
};

/// A sample of a CounterUpdater.
struct CounterSample
{
    static constexpr std::string_view name = "counter";
    static constexpr Category category = Category::Other;
    uint64_t counter = 0;
    int64_t value = 0;
};

/// The position of a type in this list is its id in the ring format.
using EventTypes = std::tuple<
    SourceBackpressure,
    SourceBufferWait,
    SourceFill,
    SourceInFlightWait,
    Enqueue,
    Dispatch,
    Exec,
    TaskQueueWait,
    Emit,
    NetSend,
    NetRecv,
    CounterSample,
    NetDequeue,
    NetEncoded,
    NetAcked,
    NetDecoded,
    NetQueued,
    SystemSubmitQuery,
    SystemStartQuery,
    SystemStopQuery,
    QueryStarted,
    QueryStopRequested,
    QueryStopped,
    PipelineStarted,
    PipelineStopped,
    TaskStarted,
    TaskCompleted,
    TaskEmitted,
    TaskExpired,
    HandoffSend,
    HandoffTake,
    HandoffCall,
    HandoffReturn,
    UdfCalls>;

namespace detail
{
template <typename Event, typename... Events>
consteval uint16_t indexOf(std::tuple<Events...>*)
{
    uint16_t index = 0;
    (void)((std::is_same_v<Event, Events> ? false : (++index, true)) && ...);
    return index;
}
}

template <typename Event>
constexpr uint16_t typeId = detail::indexOf<Event>(static_cast<EventTypes*>(nullptr));

/// Empty event types record no payload.
template <typename Event>
constexpr uint32_t payloadSize = std::is_empty_v<Event> ? 0 : sizeof(Event);

/// Whether events are recorded. A cache line of its own keeps the flag in the L1 cache of every core that reads it, as long as
/// recording is not switched. Spans that are open when it is switched lose their begin or their end.
constexpr size_t CACHE_LINE_BYTES = 64;

struct alignas(CACHE_LINE_BYTES) RecordingSwitch
{
    std::atomic<bool> on{false};
};

inline RecordingSwitch recordingSwitch; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables) the process-wide switch

inline bool isRecording() noexcept
{
    return recordingSwitch.on.load(std::memory_order_relaxed);
}

/// Turns recording on or off for the whole process.
void setRecording(bool enabled);

/// Restricts per-buffer events to queries whose printed QueryId contains `filter`; an empty filter selects every query. Applies to
/// queries that start afterwards.
void setQueryFilter(std::string filter);

/// Prefix of the files of the ring backend, `<prefix>.<pid>.bin` and `.plan`. Applies until recording first turns on.
void setFilePrefix(std::string prefix);

/// Forwards an event to the backends. Use begin(), end() and instant().
void record(uint16_t type, Kind kind, const void* payload, uint32_t size) noexcept;

template <typename Event>
void emit(Kind kind, const Event& event) noexcept
{
    static_assert(std::is_trivially_copyable_v<Event>, "Event types are copied into the trace as bytes");
    static_assert(typeId<Event> < std::tuple_size_v<EventTypes>, "Event types must be listed in EventTypes");
    if (isRecording())
    {
        record(typeId<Event>, kind, &event, payloadSize<Event>);
    }
}

/// A span starts or ends now on the calling thread. Spans of the same type on one thread do not overlap, so an end closes the last
/// begin of its type on that thread.
template <typename Event>
void begin(const Event& event) noexcept
{
    emit(Kind::Begin, event);
}

template <typename Event>
void end(const Event& event) noexcept
{
    emit(Kind::End, event);
}

template <typename Event>
void instant(const Event& event) noexcept
{
    emit(Kind::Instant, event);
}

/// A span over the lifetime of the scope. Fields changed through event() before the scope ends are recorded at its end.
template <typename Event>
class Scope
{
public:
    Scope(bool enabled, const Event& event) : enabled(enabled), recorded(event)
    {
        if (enabled)
        {
            begin(recorded);
        }
    }

    Scope(const Scope&) = delete;
    Scope(Scope&&) = delete;
    Scope& operator=(const Scope&) = delete;
    Scope& operator=(Scope&&) = delete;

    ~Scope()
    {
        if (enabled)
        {
            end(recorded);
        }
    }

    Event& event() { return recorded; }

private:
    bool enabled;
    Event recorded;
};

/// Samples a value, e.g. a queue length, every millisecond on the event trace's sampler thread while the CounterUpdater is alive and
/// recording is on.
/// Samples are recorded when the value changes. Not tied to a query, so the samples show what happened around traced buffers.
///
/// The destructor waits for a running sample to finish, so `sample` may use everything that outlives the CounterUpdater; declare
/// it after the members it captures. `sample` must be cheap, must not throw, and must not block on a lock that is held while a
/// CounterUpdater is created or destroyed.
class CounterUpdater
{
public:
    CounterUpdater(std::string_view name, std::function<int64_t()> sample);
    ~CounterUpdater();

    CounterUpdater(const CounterUpdater&) = delete;
    CounterUpdater(CounterUpdater&&) = delete;
    CounterUpdater& operator=(const CounterUpdater&) = delete;
    CounterUpdater& operator=(CounterUpdater&&) = delete;

private:
    uint64_t id;
};

/// Whether the query with this printed QueryId passes the query filter.
bool traces(std::string_view queryDescription);
/// Pipeline graph of a started query, for the offline stitcher. Dropped while the files of the ring backend do not exist yet.
void writePlan(std::string_view plan);

/// Set by the worker thread for the task it executes, for code that runs inside a pipeline without knowing its query.
inline thread_local bool currentTaskTraced = false; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables) per thread

/// What the current task spent on IN_PROCESS UDFs, see UdfCalls.
struct UdfTime
{
    uint64_t calls = 0;
    uint64_t waited = 0;
    uint64_t ran = 0;
};

inline thread_local UdfTime currentUdfTime; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables) per thread

/// Records currentUdfTime, if the task called UDFs.
inline void udfTimeSpent(const Key& key, const uint64_t pipeline) noexcept
{
    if (const auto& spent = currentUdfTime; spent.calls != 0)
    {
        instant(UdfCalls{.key = key, .pipeline = pipeline, .calls = spent.calls, .waited = spent.waited, .ran = spent.ran});
    }
}

/// The trace of the channel of an operator that works outside the worker threads, see HandoffSend. The channel has one.
class HandoffTrace
{
public:
    explicit HandoffTrace(std::string_view channelId) : channel(channelTag(channelId)) { }

    /// Before the sink pushes a buffer. Pass the result to `sent` if the push succeeded.
    [[nodiscard]] uint64_t sending() noexcept
    {
        if (!currentTaskTraced || !isRecording())
        {
            if (traced.load(std::memory_order_relaxed))
            {
                traced.store(false, std::memory_order_relaxed);
            }
            return 0;
        }
        if (!traced.load(std::memory_order_relaxed))
        {
            traced.store(true, std::memory_order_relaxed);
        }
        return now();
    }

    void sent(const Key& key, const uint64_t time) const noexcept
    {
        if (time != 0)
        {
            instant(HandoffSend{.key = key, .channel = channel, .sent = time});
        }
    }

    /// Whether the source side records events: the query was traced when the sink pushed its last buffer.
    [[nodiscard]] bool enabled() const noexcept { return isRecording() && traced.load(std::memory_order_relaxed); }

    /// The time if the source side records events, otherwise 0.
    [[nodiscard]] uint64_t time() const noexcept { return enabled() ? now() : 0; }

    void taken(const Key& key) const noexcept
    {
        if (enabled())
        {
            instant(HandoffTake{.key = key, .channel = channel});
        }
    }

    /// `submitted` is the `time` at which the call was handed over.
    void answered(const Key& key, uint64_t lane, uint64_t submitted, uint64_t began, uint64_t ended) const noexcept
    {
        if (submitted != 0 && enabled())
        {
            instant(HandoffCall{.key = key, .channel = channel, .lane = lane, .submitted = submitted, .began = began, .ended = ended});
        }
    }

private:
    uint64_t channel;
    std::atomic<bool> traced{false};
};

/// State of the source thread. The buffer's key is only known once the buffer is emitted, so the fill span ends with it when the
/// source emits the buffer.
struct SourceState
{
    /// Whether the query of the source was traced when it emitted its last buffer. Gates the begins and ends of the next buffer,
    /// so both see the same value. The source thread learns this only from its first emit, so the first buffer of a source has
    /// no source spans.
    bool traced = false;
    uint64_t firstData = 0;
    uint64_t arrived = 0;
    bool networkSource = false;
    /// Set by the source of an operator that works outside the worker threads: when the buffer it emits next was complete, or 0.
    uint64_t handoffFinished = 0;
};

inline thread_local SourceState sourceState; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables) per source thread

/// Ends the fill span of a buffer that the source thread hands to the engine. Its pipeline is the first successor of the source.
/// A network source forwards buffers that keep their upstream key; their receive time is recorded for each successor.
template <typename Successors>
void sourceEmitted(const Key& key, const Successors& successors) noexcept
{
    auto& state = sourceState;
    if (state.handoffFinished != 0)
    {
        /// The operator knows from its sink whether the query is traced, also for its first buffer.
        for (const auto& successor : successors)
        {
            if (successor->traced)
            {
                instant(HandoffReturn{.key = key, .pipeline = successor->id.getRawValue(), .finished = state.handoffFinished});
            }
        }
        state.handoffFinished = 0;
    }
    if (state.traced)
    {
        if (state.networkSource)
        {
            for (const auto& successor : successors)
            {
                instant(NetRecv{.key = key, .pipeline = successor->id.getRawValue(), .received = state.firstData});
            }
        }
        end(SourceFill{
            .key = key, .pipeline = successors.front()->id.getRawValue(), .firstData = state.firstData, .arrived = state.arrived});
    }
    state.traced = false;
    for (const auto& successor : successors)
    {
        state.traced = state.traced || successor->traced;
    }
    state.firstData = 0;
    state.arrived = 0;
}

}

/// NOLINTBEGIN(cppcoreguidelines-macro-usage) without a backend, the macros and their arguments compile to nothing
    /// Wraps statements that only exist when event tracing is enabled.
    #define NES_EVENT(...) __VA_ARGS__
    /// Begins or ends a source span of the buffer the source thread is producing.
    #define NES_EVENT_SOURCE_BEGIN(Event) \
        (::NES::EventTrace::sourceState.traced ? ::NES::EventTrace::begin(::NES::EventTrace::Event{}) : (void)0)
    #define NES_EVENT_SOURCE_END(Event) \
        (::NES::EventTrace::sourceState.traced ? ::NES::EventTrace::end(::NES::EventTrace::Event{}) : (void)0)
    /// Sources that block waiting for input call this once data arrived, so the stitcher can start the buffer there.
    #define NES_EVENT_FIRST_DATA() \
        (::NES::EventTrace::sourceState.firstData == 0 ? (void)(::NES::EventTrace::sourceState.firstData = ::NES::EventTrace::now()) \
                                                       : (void)0)
    /// Sources whose driver or kernel reports when data reached the host call this with that time (see fromSystemTime), together
    /// with NES_EVENT_FIRST_DATA when they get the data.
    #define NES_EVENT_DATA_ARRIVED(steadyTime) \
        (::NES::EventTrace::sourceState.arrived == 0 ? (void)(::NES::EventTrace::sourceState.arrived = (steadyTime)) : (void)0)
#else
    #define NES_EVENT(...)
    #define NES_EVENT_SOURCE_BEGIN(Event) ((void)0)
    #define NES_EVENT_SOURCE_END(Event) ((void)0)
    #define NES_EVENT_FIRST_DATA() ((void)0)
    #define NES_EVENT_DATA_ARRIVED(steadyTime) ((void)0)
#endif
/// NOLINTEND(cppcoreguidelines-macro-usage)
