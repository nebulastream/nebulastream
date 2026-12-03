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

#include <AsyncSource.hpp>

#include <algorithm>
#include <chrono>
#include <compare>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <exception>
#include <expected>
#include <functional>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Async/HandoffChannel.hpp>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/RuntimeValueNautilus.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/Logger.hpp>
#include <boost/asio/awaitable.hpp>
#include <boost/asio/bind_cancellation_slot.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/co_spawn.hpp> /// NOLINT(misc-include-cleaner) Public Asio co_spawn provider; checker misattributes completion overload
#include <boost/asio/error.hpp> /// NOLINT(misc-include-cleaner) Public Asio error provider; used through operation error constants
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/steady_timer.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/this_coro.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; checker misses direct use
#include <folly/ScopeGuard.h>
#include <nautilus/val.hpp> /// NOLINT(misc-include-cleaner) Installed public Nautilus val provider; checker misattributes val uses
#include <AsyncGraphExecution.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// All Async sources share one event-loop thread; source threads wait for results.
/// Per-source strands serialize coroutine execution.
class SharedEventLoop
{
public:
    static boost::asio::io_context& context()
    {
        static SharedEventLoop loop;
        return loop.ioContext;
    }

    SharedEventLoop(const SharedEventLoop&) = delete;
    SharedEventLoop& operator=(const SharedEventLoop&) = delete;
    SharedEventLoop(SharedEventLoop&&) = delete;
    SharedEventLoop& operator=(SharedEventLoop&&) = delete;

private:
    SharedEventLoop() : work(boost::asio::make_work_guard(ioContext)), thread([this] { ioContext.run(); }) { }

    ~SharedEventLoop()
    {
        work.reset();
        ioContext.stop();
    }

    boost::asio::io_context ioContext;
    boost::asio::executor_work_guard<boost::asio::io_context::executor_type> work;
    /// Declared last: joined before the context it runs is destroyed.
    std::jthread thread;
};

constexpr std::chrono::milliseconds RETRY_BACKOFF{100};
/// Caps the backoff at 100 ms * 2^10, about 100 s.
constexpr size_t MAX_BACKOFF_DOUBLINGS = 10;
}

Schema<QualifiedErasedConfigField, Ordered> AsyncSource::getConfigSchema()
{
    return Schema<QualifiedErasedConfigField, Ordered>{std::vector<QualifiedErasedConfigField>{}};
}

std::expected<AsyncSourceConfig, Exception> AsyncSourceConfig::fromConfig(const InstantiatedConfig&)
{
    return std::unexpected{
        InvalidConfigParameter("Async sources require a planner-supplied call graph and channel, not literal configuration")};
}

struct AsyncSource::Impl
{
    struct CallState
    {
        /// The concrete config was created and restored with the graph; never replay its factory here.
        AsyncOperator asyncOperator;
        /// One shared operator-state group with independent slot state for each admitted row slot.
        std::vector<AsyncExecutionContext> contexts;
    };

    /// A handed-off buffer whose rows are processed.
    struct InFlightBuffer
    {
        explicit InFlightBuffer(const TupleBuffer& source)
            : input(source.getNumberOfTuples() > 0 ? source : TupleBuffer{})
            , originId(source.getOriginId())
            , sequenceNumber(source.getSequenceNumber())
            , chunkNumber(source.getChunkNumber())
            , lastChunk(source.isLastChunk())
            , watermark(source.getWatermark())
            , creationTimestamp(source.getCreationTimestampInMS())
            , rows(source.getNumberOfTuples())
            , unfinishedRows(rows)
            , results(rows)
            , done(rows == 0)
        {
            PRECONDITION(
                sequenceNumber != INVALID_SEQ_NUMBER && chunkNumber != INVALID_CHUNK_NUMBER,
                "Handed-off buffer must carry valid sequence and chunk numbers");
        }

        TupleBuffer input;
        OriginId originId = INVALID_ORIGIN_ID;
        SequenceNumber sequenceNumber = INVALID_SEQ_NUMBER;
        ChunkNumber chunkNumber = INVALID_CHUNK_NUMBER;
        bool lastChunk = true;
        Timestamp watermark{Timestamp::INITIAL_VALUE};
        Timestamp creationTimestamp{Timestamp::INITIAL_VALUE};
        size_t rows = 0;
        /// Guarded by `InFlightState::mutex`.
        size_t nextRow = 0;
        size_t unfinishedRows = 0;
        /// Source thread only (after the completed buffer is popped into `activeOutput`).
        size_t nextOutputRow = 0;
        /// Each row coroutine writes its own result entry, with positions corresponding to outputMappings.
        /// The source thread reads results only after done is published under InFlightState::mutex.
        std::vector<std::optional<SharedRuntimeValues>> results;
        /// Guarded by `InFlightState::mutex`.
        bool done = false;
    };

    struct SequenceKey
    {
        OriginId originId;
        SequenceNumber sequenceNumber;
        std::strong_ordering operator<=>(const SequenceKey&) const = default;
    };

    struct SequenceChunkState
    {
        ChunkNumber::Underlying nextChunkCounter = ChunkNumber::INITIAL;
        ChunkNumber lastIncomingChunk = INVALID<ChunkNumber>;
        size_t seenIncomingChunks = 0;
    };

    /// What the source thread and the strand share; everything here is guarded by `mutex`.
    struct InFlightState
    {
        std::mutex mutex;
        std::condition_variable_any changed;
        /// Owns the admitted handles in input/output order; other pipelines may retain the underlying buffers.
        /// End insertion and front removal preserve borrowed element references.
        /// Active rows borrow elements; an element is moved out only after its last completion callback publishes done.
        std::deque<InFlightBuffer> buffers;
        size_t unstartedRows = 0;
        size_t runningRows = 0;
        std::optional<AsyncError> failure;
        /// Set by the channel when a buffer arrives or it closes; reset by the source thread before it looks.
        bool channelChanged = false;
    };

    Impl(const AsyncSourceConfig& config, const SourceDescriptor& sourceDescriptor, HandoffChannel::Receiver receiver);
    Impl(const Impl&) = delete;
    Impl& operator=(const Impl&) = delete;
    Impl(Impl&&) = delete;
    Impl& operator=(Impl&&) = delete;
    ~Impl();

    void open(std::shared_ptr<AbstractBufferProvider> provider);
    void close();
    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken);

    /// Service retries belong to the shared producer invocation, never to its subscribers.
    boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> callWithRetries(AsyncCall::Ptr node, size_t slot, AsyncInputValues inputs);
    /// Borrows a deque element until its co_spawn completion callback publishes done; the in-flight state outlives every row.
    boost::asio::awaitable<AsyncResult<void>> processRow(size_t slot, InFlightBuffer* buffer, size_t row);

    /// Source thread only.
    FillTupleBufferResult emitNextChunk(TupleBuffer& output);
    /// Cancels every row in flight and returns once none is running and no handler of this source is left on the strand.
    void cancelAndDrain();

    /// Strand only: starts rows while a slot is free.
    void startRows();

    /// Maximum rows in flight at the same time.
    size_t maxConcurrency;
    Schema<QualifiedUnboundField, Ordered> outputSchema;
    std::shared_ptr<const TupleBufferRef> inputBufferRef;
    std::shared_ptr<const TupleBufferRef> outputBufferRef;
    std::shared_ptr<const AsyncCallGraph> graph;
    std::unordered_map<AsyncCall::Ptr, CallState> calls;
    std::vector<AsyncOutputMapping> outputMappings;

    /// Taken when the source is created, so that a source that fails afterwards still releases the channel.
    HandoffChannel::Receiver channel;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    /// All coroutines of this source run here, so its state is never touched by two loop threads at once.
    boost::asio::strand<boost::asio::io_context::executor_type> strand;

    /// Source thread only: the channel is closed and drained, plus any multi-chunk emission in progress.
    bool inputExhausted = false;
    std::optional<InFlightBuffer> activeOutput;
    std::map<SequenceKey, SequenceChunkState> sequenceChunkStates;
    std::shared_ptr<InFlightState> inFlight = std::make_shared<InFlightState>();
    /// Strand only. A row in flight holds one slot: its per-call contexts and its cancellation signal.
    std::vector<size_t> freeSlots;
    std::vector<boost::asio::cancellation_signal> cancelSignals;
    std::vector<AsyncGraphExecution*> executions;
    bool stopping = false;
};

/// Failure to drain is fatal: pending callbacks may still borrow this source and its buffers.
/// NOLINTNEXTLINE(bugprone-exception-escape) cleanup scheduling may allocate; destruction must not continue on failure
AsyncSource::Impl::~Impl()
{
    cancelAndDrain();
    channel.close();
}

AsyncSource::Impl::Impl(const AsyncSourceConfig& config, const SourceDescriptor& sourceDescriptor, HandoffChannel::Receiver receiver)
    : maxConcurrency(config.maxConcurrency.get())
    , outputSchema(sourceDescriptor.getSchema())
    , graph(std::make_shared<const AsyncCallGraph>(config.calls))
    , outputMappings(graph->getOutputs())
    , channel(std::move(receiver))
    , strand(boost::asio::make_strand(SharedEventLoop::context()))
{
    PRECONDITION(
        outputMappings.size() == outputSchema.size(),
        "AsyncSource output schema has {} fields, but call graph exports {}",
        outputSchema.size(),
        outputMappings.size());
    for (const auto& mapping : outputMappings)
    {
        const auto schemaField
            = std::ranges::find_if(outputSchema, [&](const auto& field) { return field.getFullyQualifiedName() == mapping.field; });
        PRECONDITION(schemaField != outputSchema.end(), "Async output field {} is absent from AsyncSource schema", mapping.field);
        PRECONDITION(
            schemaField->getDataType() == mapping.value.getDataType(),
            "Async output field {} has type {}, expected {}",
            mapping.field,
            mapping.value.getDataType(),
            schemaField->getDataType());
    }

    for (const auto& node : graph->getCalls())
    {
        std::vector<AsyncExecutionContext> contexts;
        contexts.reserve(maxConcurrency);
        const AsyncExecutionContext operatorContext;
        for (size_t slot = 0; slot < maxConcurrency; ++slot)
        {
            contexts.push_back(operatorContext.createSlotContext());
        }
        calls.emplace(node, CallState{.asyncOperator = node->getAsyncOperator(), .contexts = std::move(contexts)});
    }
    cancelSignals = std::vector<boost::asio::cancellation_signal>(maxConcurrency);
    executions.resize(maxConcurrency);
    for (size_t slot = maxConcurrency; slot > 0; --slot)
    {
        freeSlots.push_back(slot - 1);
    }
    channel.setListener(
        [weakInFlight = std::weak_ptr<InFlightState>(inFlight)]
        {
            if (const auto state = weakInFlight.lock())
            {
                {
                    const std::scoped_lock lock(state->mutex);
                    state->channelChanged = true;
                }
                state->changed.notify_all();
            }
        });
}

void AsyncSource::Impl::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    bufferProvider = std::move(provider);
    inputBufferRef
        = LowerSchemaProvider::lowerSchema(bufferProvider->getBufferSize(), graph->getInputSchema(), MemoryLayoutType::ROW_LAYOUT);
    outputBufferRef = LowerSchemaProvider::lowerSchema(bufferProvider->getBufferSize(), outputSchema, MemoryLayoutType::ROW_LAYOUT);
    if (outputSchema.size() > 0)
    {
        PRECONDITION(
            outputBufferRef->getCapacity() > 0,
            "Output buffer size {} cannot hold a single async output row",
            bufferProvider->getBufferSize());
    }
}

void AsyncSource::Impl::close()
{
    /// Also after a failure or a stop request, which already drained: rows of this source must not outlive it.
    cancelAndDrain();
    channel.close();
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param) a coroutine has to own what it reads after its first suspension
boost::asio::awaitable<AsyncResult<SharedRuntimeValues>>
AsyncSource::Impl::callWithRetries(AsyncCall::Ptr node, const size_t slot, AsyncInputValues inputs)
{
    auto& call = calls.at(node);
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) slot comes from the bounded free-slot pool
    auto preparedResult = call.asyncOperator.prepare(call.contexts[slot], inputs);
    if (!preparedResult)
    {
        co_return std::unexpected(AsyncError{.exception = std::move(preparedResult.error())});
    }
    auto prepared = std::move(*preparedResult);
    PRECONDITION(prepared, "Async operator preparation must return an invocation");
    const auto retryLimit = prepared->getMaxRetries();
    for (size_t attempt = 0;; ++attempt)
    {
        /// Result shape/type invariants are checked by the graph, outside retries.
        auto outcome = co_await prepared->executeAttempt();
        if (outcome)
        {
            co_return outcome;
        }
        if (!outcome.error().retryable || attempt >= retryLimit)
        {
            co_return outcome;
        }
        if ((co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
        {
            co_return std::unexpected(AsyncError::cancelled());
        }
        const auto backoff = RETRY_BACKOFF * (size_t{1} << std::min<size_t>(attempt, MAX_BACKOFF_DOUBLINGS));
        NES_WARNING(
            "Async call of {} failed, attempt {} of {} follows in {} ms",
            node->getFunctionType(),
            attempt + 2,
            retryLimit + 1,
            backoff.count());
        boost::asio::steady_timer timer{co_await boost::asio::this_coro::executor, backoff};
        boost::system::error_code waitError; /// NOLINT(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
        co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, waitError));
        if ((co_await boost::asio::this_coro::cancellation_state).cancelled() != boost::asio::cancellation_type::none)
        {
            co_return std::unexpected(AsyncError::cancelled());
        }
        if (waitError)
        {
            co_return std::unexpected(AsyncError{.exception = IOError(waitError.message())});
        }
    }
}

/// The in-flight state retains this deque element until its co_spawn completion callback marks its last row done, or shutdown drains all rows.
boost::asio::awaitable<AsyncResult<void>> AsyncSource::Impl::processRow(const size_t slot, InFlightBuffer* buffer, const size_t row)
{
    PRECONDITION(buffer != nullptr, "processRow requires a non-null InFlightBuffer");
    co_await boost::asio::this_coro::throw_if_cancelled(false);
    if (stopping)
    {
        co_return std::unexpected(AsyncError::cancelled());
    }
    AsyncGraphExecution execution(
        strand,
        graph,
        [layout = inputBufferRef, input = buffer->input, row](const InputFieldReference& field)
        {
            /// NOLINTBEGIN(misc-include-cleaner) nautilus::val is declared by public nautilus/val.hpp.
            const RecordBuffer recordBuffer{BorrowedNautilusBuffer::from(nautilus::val<const TupleBuffer*>{std::addressof(input)})};
            auto index = nautilus::val<uint64_t>{row};
            /// NOLINTEND(misc-include-cleaner)
            const auto record = layout->readRecord({field.getField()}, recordBuffer, index);
            return fromVarVal(record.read(field.getField()), field.getDataType());
        },
        [this, slot](AsyncCall::Ptr node, AsyncInputValues inputs) { return callWithRetries(std::move(node), slot, std::move(inputs)); });
    executions.at(slot) = std::addressof(execution);
    const auto clearExecution = folly::makeGuard([this, slot] { executions.at(slot) = nullptr; });
    auto outcome = co_await execution.run();
    if (!outcome)
    {
        co_return std::unexpected(std::move(outcome.error()));
    }
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) row is admitted within the sized results array
    buffer->results[row] = std::move(*outcome);
    co_return AsyncResult<void>{};
}

void AsyncSource::Impl::startRows()
{
    bool started = false;
    while (!stopping && !freeSlots.empty())
    {
        std::unique_lock lock(inFlight->mutex);
        const auto next = std::ranges::find_if(inFlight->buffers, [](const auto& candidate) { return candidate.nextRow < candidate.rows; });
        if (inFlight->failure.has_value() || next == inFlight->buffers.end())
        {
            break;
        }
        auto& buffer = *next;
        const auto row = buffer.nextRow++;
        --inFlight->unstartedRows;
        ++inFlight->runningRows;
        lock.unlock();
        started = true;
        const auto slot = freeSlots.back();
        freeSlots.pop_back();
        /// NOLINTBEGIN(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) slot indexes equally sized per-slot storage
        boost::asio::co_spawn( /// NOLINT(misc-include-cleaner) co_spawn is declared by public boost/asio/co_spawn.hpp.
            strand,
            processRow(slot, std::addressof(buffer), row),
            boost::asio::bind_cancellation_slot(
                cancelSignals[slot].slot(),
                [this, &buffer, slot]([[maybe_unused]] const std::exception_ptr& error, const AsyncResult<void>& outcome)
                {
                    INVARIANT(!error, "Async row coroutine threw an unhandled exception instead of returning AsyncError");
                    freeSlots.push_back(slot);
                    {
                        const std::scoped_lock completionLock(inFlight->mutex);
                        --inFlight->runningRows;
                        /// A row cancelled because the query stops did not fail.
                        if (!stopping && !inFlight->failure.has_value() && !outcome)
                        {
                            inFlight->failure = outcome.error();
                        }
                        if (--buffer.unfinishedRows == 0)
                        {
                            /// Every row now owns its materialized output RuntimeValues, so release the read-only input buffer immediately.
                            buffer.input = TupleBuffer{};
                            buffer.done = true;
                        }
                        /// No buffer access after releasing this lock: the source may now move it out or clear it during shutdown.
                    }
                    inFlight->changed.notify_all();
                    startRows();
                }));
        /// NOLINTEND(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access)
    }
    if (started)
    {
        /// Fewer rows wait to start, which may let the source thread take the next buffer.
        inFlight->changed.notify_all();
    }
}

Source::FillTupleBufferResult AsyncSource::Impl::emitNextChunk(TupleBuffer& output)
{
    PRECONDITION(activeOutput.has_value(), "emitNextChunk requires an active completed buffer");
    auto& buffer = *activeOutput;

    size_t writtenRows = 0;
    bool isEndOfIncomingChunk = true;
    if (buffer.rows > 0)
    {
        const size_t capacity = outputSchema.size() == 0 ? buffer.rows : outputBufferRef->getCapacity();
        PRECONDITION(capacity > 0, "Output buffer capacity must be positive");
        const size_t startRow = buffer.nextOutputRow;
        writtenRows = std::min(buffer.rows - startRow, capacity);

        /// NOLINTBEGIN(misc-include-cleaner) nautilus::val is declared by public nautilus/val.hpp.
        const RecordBuffer recordBuffer{BorrowedNautilusBuffer::from(nautilus::val<TupleBuffer*>{std::addressof(output)})};
        const nautilus::val<AbstractBufferProvider*> providerVal{bufferProvider.get()};
        /// NOLINTEND(misc-include-cleaner)
        for (size_t outRow = 0; outRow < writtenRows; ++outRow)
        {
            /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) results is sized to buffer.rows
            auto& rowResult = buffer.results[startRow + outRow];
            INVARIANT(rowResult.has_value(), "A completed async row must have a result");
            Record record;
            for (size_t position = 0; position < outputMappings.size(); ++position)
            {
                /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-avoid-unchecked-container-access) completed results match graph output shape
                record.write(outputMappings[position].field, toVarVal((*rowResult)[position]));
            }
            /// NOLINTNEXTLINE(misc-include-cleaner) nautilus::val is declared by public nautilus/val.hpp.
            auto recordIndex = nautilus::val<uint64_t>{outRow};
            const auto written = outputBufferRef->writeRecord(recordIndex, recordBuffer, record, providerVal);
            INVARIANT(static_cast<bool>(written.successful), "async output row must fit the output buffer");
            rowResult.reset();
        }
        buffer.nextOutputRow = startRow + writtenRows;
        isEndOfIncomingChunk = (buffer.nextOutputRow == buffer.rows);
    }

    output.setOriginId(buffer.originId);
    output.setSequenceNumber(buffer.sequenceNumber);
    output.setWatermark(buffer.watermark);
    output.setCreationTimestampInMS(buffer.creationTimestamp);

    const SequenceKey key{.originId = buffer.originId, .sequenceNumber = buffer.sequenceNumber};
    auto& state = sequenceChunkStates[key];
    output.setChunkNumber(ChunkNumber(state.nextChunkCounter++));
    output.setLastChunk(false);
    if (isEndOfIncomingChunk)
    {
        if (buffer.lastChunk)
        {
            INVARIANT(
                state.lastIncomingChunk == INVALID<ChunkNumber>,
                "Received multiple last chunks for origin {} sequence {}",
                buffer.originId,
                buffer.sequenceNumber);
            state.lastIncomingChunk = buffer.chunkNumber;
        }
        ++state.seenIncomingChunks;
        if (state.lastIncomingChunk != INVALID<ChunkNumber>
            && state.seenIncomingChunks - 1 == state.lastIncomingChunk.getRawValue() - ChunkNumber::INITIAL)
        {
            sequenceChunkStates.erase(key);
            output.setLastChunk(true);
        }
        activeOutput.reset();
    }
    return FillTupleBufferResult::withBytes(writtenRows);
}

void AsyncSource::Impl::cancelAndDrain()
{
    boost::asio::post(
        strand,
        [this]
        {
            stopping = true;
            for (auto* const execution : executions)
            {
                if (execution != nullptr)
                {
                    execution->cancel();
                }
            }
            for (auto& signal : cancelSignals)
            {
                signal.emit(boost::asio::cancellation_type::terminal);
            }
        });
    {
        std::unique_lock lock(inFlight->mutex);
        inFlight->changed.wait(lock, [this] { return inFlight->runningRows == 0; });
        inFlight->buffers.clear();
        inFlight->unstartedRows = 0;
    }
    /// The strand runs handlers in the order they were posted: once this one ran, no handler of this source is left.
    std::promise<void> drained;
    boost::asio::post(strand, [&drained] { drained.set_value(); });
    drained.get_future().wait();
    activeOutput.reset();
    sequenceChunkStates.clear();
}

Source::FillTupleBufferResult AsyncSource::Impl::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    /// The next buffer is taken once the rows waiting to start would no longer keep every slot busy, so the calls
    /// run across buffer boundaries while the channel, not this source, holds what the calls cannot keep up with.
    const auto wantsInput
        = [this] { return !inputExhausted && inFlight->buffers.size() < maxConcurrency && inFlight->unstartedRows < maxConcurrency; };
    const auto hasReadyBuffer = [this] { return !inFlight->buffers.empty() && inFlight->buffers.front().done; };

    std::unique_lock lock(inFlight->mutex);
    while (!activeOutput.has_value())
    {
        if (inFlight->failure.has_value())
        {
            auto exception = std::move(inFlight->failure->exception);
            lock.unlock();
            cancelAndDrain();
            throw std::move(exception);
        }
        if (hasReadyBuffer())
        {
            activeOutput = std::move(inFlight->buffers.front());
            inFlight->buffers.pop_front();
            break;
        }
        if (stopToken.stop_requested())
        {
            lock.unlock();
            cancelAndDrain();
            return FillTupleBufferResult::eos();
        }
        if (wantsInput())
        {
            inFlight->channelChanged = false;
            lock.unlock();
            if (auto input = channel.tryPop())
            {
                InFlightBuffer buffer(*input);
                const auto rows = buffer.rows;
                input.reset();
                lock.lock();
                inFlight->buffers.push_back(std::move(buffer));
                inFlight->unstartedRows += rows;
                if (rows > 0)
                {
                    boost::asio::post(strand, [this] { startRows(); });
                }
                continue;
            }
            inputExhausted = channel.exhausted();
            lock.lock();
        }
        if (inputExhausted && inFlight->buffers.empty())
        {
            return FillTupleBufferResult::eos();
        }
        if (!inFlight->changed.wait(
                lock,
                stopToken,
                [&] { return inFlight->failure.has_value() || hasReadyBuffer() || (wantsInput() && inFlight->channelChanged); }))
        {
            lock.unlock();
            cancelAndDrain();
            return FillTupleBufferResult::eos();
        }
    }
    lock.unlock();
    return emitNextChunk(tupleBuffer);
}

AsyncSource::AsyncSource(const AsyncSourceConfig& config, const SourceDescriptor& sourceDescriptor)
    : impl(std::make_unique<Impl>(config, sourceDescriptor, config.channel->takeReceiver()))
{
}

AsyncSource::~AsyncSource() = default;

void AsyncSource::open(std::shared_ptr<AbstractBufferProvider> bufferProvider)
{
    impl->open(std::move(bufferProvider));
}

void AsyncSource::close()
{
    impl->close();
}

Source::FillTupleBufferResult AsyncSource::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    return impl->fillTupleBuffer(tupleBuffer, stopToken);
}

std::ostream& AsyncSource::toString(std::ostream& str) const
{
    return str << "AsyncSource";
}

}
