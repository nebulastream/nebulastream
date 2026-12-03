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

#include <SourceThread.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <exception>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <tuple>
#include <utility>
#include <variant>
#include <Codecs/Decoder.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceReturnType.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/Logger.hpp>
#include <cpptrace/from_current.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <Thread.hpp>
#include <scope_guard.hpp>

namespace NES
{

SourceThread::SourceThread(
    BackpressureListener backpressureListener,
    OriginId originId,
    std::shared_ptr<AbstractBufferProvider> poolProvider,
    std::unique_ptr<Source> sourceImplementation,
    std::unique_ptr<Decoder> decoder)
    : originId(originId)
    , localBufferManager(std::move(poolProvider))
    , sourceImplementation(std::move(sourceImplementation))
    , decoder(std::move(decoder))
    , backpressureListener(std::move(backpressureListener))
{
    PRECONDITION(this->localBufferManager, "Invalid buffer manager");
}

/// Returns nullopt iff stop was requested.
static std::optional<TupleBuffer> getBufferUnlessStopped(AbstractBufferProvider& bufferProvider, const std::stop_token& stopToken)
{
    std::optional<TupleBuffer> buffer;
    while (!buffer && !stopToken.stop_requested())
    {
        buffer = bufferProvider.getBufferWithTimeout(std::chrono::milliseconds(25));
    }
    return buffer;
}

namespace
{
void addBufferMetaData(OriginId originId, SequenceNumber sequenceNumber, TupleBuffer& buffer)
{
    /// set the origin id for this source
    buffer.setOriginId(originId);
    /// set the creation timestamp
    buffer.setCreationTimestampInMS(Timestamp::nowInMilliseconds());
    /// Set the sequence number of this buffer.
    /// A data source generates a monotonic increasing sequence number
    buffer.setSequenceNumber(sequenceNumber);
    buffer.setChunkNumber(INITIAL_CHUNK_NUMBER);
    buffer.setLastChunk(true);
    NES_TRACE(
        "Setting the buffer metadata for source {} with originId={} sequenceNumber={} chunkNumber={} lastChunk={}",
        buffer.getOriginId(),
        buffer.getOriginId(),
        buffer.getSequenceNumber(),
        buffer.getChunkNumber(),
        buffer.isLastChunk());
}

/// Returns false if a stop was requested while the buffer waited for space in the query.
using EmitFn = std::function<bool(TupleBuffer&&, bool addBufferMetadata)>;

/// Ends a decode call that waits for a buffer or for space in the query once a stop is requested.
/// It unwinds the decoder, which then needs neither to check for a stop nor to return a status from every call.
struct DecodingStopped
{
};

/// Gives the decoder buffers from the source's pool and passes its output into the query.
class SourceDecoderContext final : public DecoderContext
{
public:
    SourceDecoderContext(std::shared_ptr<AbstractBufferProvider> bufferProvider, const std::stop_token& stopToken, const EmitFn& emitFn)
        : bufferProvider(std::move(bufferProvider)), stopToken(stopToken), emitFn(emitFn)
    {
    }

    TupleBuffer allocateBuffer() override
    {
        if (auto buffer = getBufferUnlessStopped(*bufferProvider, stopToken))
        {
            return std::move(*buffer);
        }
        throw DecodingStopped{};
    }

    /// Decoded buffers are new buffers, so they always get the source's metadata.
    void emit(TupleBuffer decoded) override
    {
        if (not emitFn(std::move(decoded), true))
        {
            throw DecodingStopped{};
        }
    }

    [[nodiscard]] std::shared_ptr<AbstractBufferProvider> getBufferProvider() const override { return bufferProvider; }

private:
    std::shared_ptr<AbstractBufferProvider> bufferProvider;
    /// NOLINTBEGIN(cppcoreguidelines-avoid-const-or-ref-data-members) the source thread's routine outlives the context
    const std::stop_token& stopToken;
    const EmitFn& emitFn;
    /// NOLINTEND(cppcoreguidelines-avoid-const-or-ref-data-members)
};

SourceImplementationTermination dataSourceThreadRoutine(
    const std::stop_token& stopToken,
    BackpressureListener backpressureListener,
    Source& source,
    Decoder* decoder,
    std::shared_ptr<AbstractBufferProvider> bufferProvider,
    const EmitFn& emit)
{
    source.open(bufferProvider);
    SourceDecoderContext decoderContext{bufferProvider, stopToken, emit};
    SCOPE_SUCCESS
    {
        source.close();
    };

    /// If a source fails during fillTupleBuffer we still want to call close. However This will be handled during stack unwinding.
    /// If the close method throws again the system would terminate, we have to resort to swalling and logging the exception.
    /// The actual fillTupleBuffer failure is handled in the parent exception handler.
    SCOPE_FAIL
    {
        cpptrace::try_catch(
            [&]() { source.close(); }, []() { NES_ERROR("Source threw during failure shutdown: ", wrapExternalException().what()); });
    };

    const bool requiresMetadata = !source.addsMetadata();
    while (backpressureListener.wait(stopToken), !stopToken.stop_requested())
    {
        /// 4 Things that could happen:
        /// 1. Happy Path: Source produces a tuple buffer and emit is called. The loop continues.
        /// 2. Stop was requested by the owner of the data source. Stop is propagated to the source implementation.
        ///    The thread exits with `StopRequested`
        /// 3. EndOfStream was signaled by the source implementation. It returned 0 bytes, but the Stop Token was not triggered.
        ///    The thread exits with `EndOfStream`
        /// 4. Failure. The fillTupleBuffer method will throw an exception, the exception is propagted to the SourceThread via the return promise.
        ///    The thread exists with an exception

        auto emptyBuffer = getBufferUnlessStopped(*bufferProvider, stopToken);
        if (!emptyBuffer)
        {
            return {SourceImplementationTermination::StopRequested};
        }

        const auto fillTupleResult = source.fillTupleBuffer(*emptyBuffer, stopToken);

        if (!fillTupleResult.isEoS())
        {
            /// The source read in raw bytes, thus we don't know the number of tuples yet.
            /// The InputFormatter expects that the source set the number of bytes this way and uses it to determine the number of tuples.
            emptyBuffer->setNumberOfTuples(fillTupleResult.getNumberOfBytes());
            if (decoder == nullptr)
            {
                emit(std::move(*emptyBuffer), requiresMetadata);
            }
            else
            {
                try
                {
                    decoder->decode(*emptyBuffer, decoderContext);
                }
                catch (const DecodingStopped&)
                {
                    return {SourceImplementationTermination::StopRequested};
                }
            }
        }
        else
        {
            if (stopToken.stop_requested())
            {
                return {SourceImplementationTermination::StopRequested};
            }
            if (decoder != nullptr)
            {
                try
                {
                    decoder->flush(decoderContext);
                }
                catch (const DecodingStopped&)
                {
                    return {SourceImplementationTermination::StopRequested};
                }
            }

            return {SourceImplementationTermination::EndOfStream};
        }
    }
    return {SourceImplementationTermination::StopRequested};
}

void dataSourceThread(
    const std::stop_token& stopToken,
    BackpressureListener backpressureListener,
    std::promise<SourceImplementationTermination> result,
    Source* source,
    Decoder* decoder,
    SourceReturnType::EmitFunction emit,
    const OriginId originId,
    ///NOLINTNEXTLINE(performance-unnecessary-value-param) `jthread` does not allow references
    std::shared_ptr<AbstractBufferProvider> bufferProvider)
{
    size_t sequenceNumberGenerator = SequenceNumber::INITIAL;
    const EmitFn dataEmit = [&](TupleBuffer&& buffer, bool shouldAddMetadata)
    {
        if (shouldAddMetadata)
        {
            addBufferMetaData(originId, SequenceNumber(sequenceNumberGenerator++), buffer);
        }
        else
        {
            sequenceNumberGenerator = std::max(sequenceNumberGenerator, static_cast<size_t>(buffer.getSequenceNumber().getRawValue() + 1));
        }
        return emit(originId, SourceReturnType::Data{std::move(buffer)}, stopToken) == SourceReturnType::EmitResult::SUCCESS;
    };


    cpptrace::try_catch(
        [&]()
        {
            const auto termination
                = dataSourceThreadRoutine(stopToken, std::move(backpressureListener), *source, decoder, bufferProvider, dataEmit);
            if (termination.result == SourceImplementationTermination::EndOfStream)
            {
                /// A stop request must be able to interrupt every wait of the source thread, as the owner joins it after requesting stop.
                /// A stopped query does not need the final watermark or the EoS.
                if (auto watermarkBuffer = getBufferUnlessStopped(*bufferProvider, stopToken))
                {
                    watermarkBuffer->setNumberOfTuples(0);
                    addBufferMetaData(originId, SequenceNumber(sequenceNumberGenerator), *watermarkBuffer);
                    watermarkBuffer->setWatermark(Timestamp{Timestamp::INFINITE_VALUE});
                    /// A watermark-only buffer is regular data and must pass through execute before EoS.
                    if (emit(originId, SourceReturnType::Data{std::move(*watermarkBuffer)}, stopToken)
                        == SourceReturnType::EmitResult::SUCCESS)
                    {
                        emit(originId, SourceReturnType::EoS{}, stopToken);
                    }
                }
            }
            result.set_value_at_thread_exit(termination);
        },
        [&](NES::Exception& e)
        {
            result.set_exception_at_thread_exit(std::make_exception_ptr(e));
            emit(originId, SourceReturnType::Error{std::move(e)}, stopToken);
        },
        [&]()
        {
            auto exception = NES::wrapExternalException();
            auto backpressureListenerException = RunningRoutineFailure(exception.what());
            result.set_exception_at_thread_exit(std::make_exception_ptr(backpressureListenerException));
            emit(originId, SourceReturnType::Error{std::move(backpressureListenerException)}, stopToken);
        });
}
}

bool SourceThread::start(SourceReturnType::EmitFunction&& emitFunction)
{
    INVARIANT(this->originId != INVALID_ORIGIN_ID, "The id of the source is not set properly");
    if (started.exchange(true))
    {
        return false;
    }

    NES_DEBUG("Starting source with originId: {}", originId);
    std::promise<SourceImplementationTermination> terminationPromise;
    this->terminationFuture = terminationPromise.get_future();

    Thread sourceThread(
        fmt::format("DataSrc-{}", originId),
        dataSourceThread,
        backpressureListener,
        std::move(terminationPromise),
        sourceImplementation.get(),
        decoder.get(),
        std::move(emitFunction),
        originId,
        localBufferManager);
    thread = std::move(sourceThread);
    return true;
}

void SourceThread::stop()
{
    PRECONDITION(!thread.isCurrentThread(), "DataSrc Thread should never request the source termination");

    NES_DEBUG("SourceThread  {} : stop source", originId);
    thread.requestStop();
    {
        auto deletedOnScopeExit = std::move(thread);
    }
    NES_DEBUG("SourceThread  {} : stopped", originId);

    try
    {
        std::ignore = this->terminationFuture.get();
    }
    catch (const Exception& exception)
    {
        NES_ERROR("Source encountered an error: {}", exception.what());
    }
}

SourceReturnType::TryStopResult SourceThread::tryStop(std::chrono::milliseconds timeout)
{
    if (!thread.joinable())
    {
        NES_DEBUG("SourceThread {}: thread is not running", originId);
        return SourceReturnType::TryStopResult::NOT_RUNNING;
    }
    PRECONDITION(!thread.isCurrentThread(), "DataSrc Thread should never request the source termination");
    NES_DEBUG("SourceThread {}: attempting to stop source", originId);
    thread.requestStop();

    try
    {
        auto result = this->terminationFuture.wait_for(timeout);
        if (result == std::future_status::timeout)
        {
            NES_DEBUG("SourceThread {}: source was not stopped during timeout", originId);
            return SourceReturnType::TryStopResult::TIMEOUT;
        }
        auto deletedOnScopeExit = std::move(thread);
    }
    catch (const Exception& exception)
    {
        NES_ERROR("Source encountered an error: {}", exception.what());
    }

    NES_DEBUG("SourceThread {}: stopped", originId);
    return SourceReturnType::TryStopResult::SUCCESS;
}

OriginId SourceThread::getOriginId() const
{
    return this->originId;
}

std::ostream& operator<<(std::ostream& out, const SourceThread& sourceThread)
{
    out << "\nSourceThread(";
    out << "\n  originId: " << sourceThread.originId;
    out << "\n  source implementation:" << *sourceThread.sourceImplementation;
    out << ")\n";
    return out;
}
}
