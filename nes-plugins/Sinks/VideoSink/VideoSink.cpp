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

#include <VideoSink.hpp>

#include <cstddef>
#include <cstdint>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <expected>
#include <limits>
#include <memory>
#include <mutex>
#include <ostream>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <BackpressureChannel.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

extern "C"
{
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil/error.h>
#include <libavutil/imgutils.h>
#include <libavutil/opt.h>
#include <libswscale/swscale.h>
}

namespace NES
{

namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization,cert-err58-cpp)
const ConfigField<std::string> URL{
    Identifier::parse("URL"),
    "Where the video goes: a file path, or an FFmpeg network URL such as tcp://0.0.0.0:9999?listen=1",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); }};

const ConfigField<std::string> FORMAT{
    Identifier::parse("FORMAT"),
    "The container format: mpegts (default, for streams) or another FFmpeg muxer such as matroska",
    [](const ConfigLiteral& literal) { return tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{"mpegts"}};

template <uint32_t Default, uint32_t Max = std::numeric_limits<uint32_t>::max()>
ConfigField<uint32_t> positiveField(const char* name, const char* description)
{
    return ConfigField<uint32_t>{
        Identifier::parse(name),
        description,
        [](const ConfigLiteral& literal)
        { return tryGetOr<int64_t>(literal, expectedType<int64_t>()).and_then(narrowConfigValue<int64_t, uint32_t, Max, 1>); },
        Default};
}

const auto WIDTH = positiveField<1280, 16384>("WIDTH", "The width of the frames in pixels");
const auto HEIGHT = positiveField<720, 16384>("HEIGHT", "The height of the frames in pixels");
const auto FRAME_RATE_NUMERATOR = positiveField<60000>("FRAME_RATE_NUMERATOR", "The frame rate is FRAME_RATE_NUMERATOR / FRAME_RATE_DENOMINATOR");
const auto FRAME_RATE_DENOMINATOR = positiveField<1001>("FRAME_RATE_DENOMINATOR", "The frame rate is FRAME_RATE_NUMERATOR / FRAME_RATE_DENOMINATOR");
const auto KEY_FRAME_INTERVAL = positiveField<60>("KEY_FRAME_INTERVAL", "Frames between key frames");

const ConfigField<uint64_t> BIT_RATE{
    Identifier::parse("BIT_RATE"),
    "The target bit rate in bits per second",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t, std::numeric_limits<int64_t>::max(), 1>);
    },
    uint64_t{4000000}};
/// NOLINTEND(bugprone-throwing-static-initialization,cert-err58-cpp)

std::string avError(const int code)
{
    std::array<char, AV_ERROR_MAX_STRING_SIZE> text{};
    av_strerror(code, text.data(), text.size());
    return std::string{text.data()};
}

/// Aborts a blocking open (e.g. waiting for a viewer) when the sink stops. Once the output is open, FFmpeg also calls this
/// during writes; those must not abort, or the end of the video (the last packets and the trailer) is lost on stop.
/// Buffers (usually one frame each) that wait for the encoder thread before the sink backpressures the query: about 1 s of
/// video at 60 frames per second, enough to absorb the frames of a window that arrive at once.
constexpr size_t INPUT_CAPACITY = 64;
constexpr auto BACKPRESSURE_RETRY_INTERVAL = std::chrono::milliseconds(10);

int interruptCallback(void* opaque)
{
    const auto* const state = static_cast<const std::pair<std::atomic_bool, std::atomic_bool>*>(opaque);
    return state->first.load() && !state->second.load() ? 1 : 0;
}
}

Schema<QualifiedErasedConfigField, Ordered> VideoSink::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("VIDEO_SINK"),
        URL,
        FORMAT,
        WIDTH,
        HEIGHT,
        FRAME_RATE_NUMERATOR,
        FRAME_RATE_DENOMINATOR,
        BIT_RATE,
        KEY_FRAME_INTERVAL);
}

std::expected<VideoSinkConfig, Exception> VideoSinkConfig::fromConfig(const InstantiatedConfig& config)
{
    return VideoSinkConfig{
        .url = config.get(URL),
        .format = config.get(FORMAT),
        .width = config.get(WIDTH),
        .height = config.get(HEIGHT),
        .frameRateNumerator = config.get(FRAME_RATE_NUMERATOR),
        .frameRateDenominator = config.get(FRAME_RATE_DENOMINATOR),
        .bitRate = config.get(BIT_RATE),
        .keyFrameInterval = config.get(KEY_FRAME_INTERVAL)};
}

VideoSink::VideoSink(BackpressureController backpressureController, const VideoSinkConfig& config, const SinkDescriptor& sinkDescriptor)
    : Sink(std::move(backpressureController))
    , config(config)
    , backpressureHandler(sinkDescriptor.getBackpressureUpperThreshold(), sinkDescriptor.getBackpressureLowerThreshold())
    , inputCapacity(INPUT_CAPACITY)
    , nextSequence(SequenceNumber::INITIAL)
{
    /// The row layout of NATIVE buffers: the fields one after the other, each with a leading null byte if it is nullable.
    std::optional<size_t> image;
    for (const auto& field : *NES::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor.getSchema()))
    {
        const auto& type = field.getDataType();
        if (!image && type.type == DataType::Type::VARSIZED)
        {
            image = tupleSize + (type.nullable ? 1 : 0);
        }
        tupleSize += type.getSizeInBytesWithNull();
    }
    if (!image)
    {
        throw InvalidConfigParameter("VideoSink: the sink schema needs a VARSIZED field with the frame's RGB24 pixels");
    }
    imageOffset = *image;
}

VideoSink::~VideoSink()
{
    if (encoderThread.joinable())
    {
        encoderThread.request_stop();
        encoderThread.join();
    }
    openState.first = true;
    if (opener.joinable())
    {
        opener.join();
    }
    closeOutput(false);
    sws_freeContext(scaler);
    av_packet_free(&packet);
    av_frame_free(&frame);
    avcodec_free_context(&encoder);
}

void VideoSink::start(PipelineExecutionContext&)
{
    const AVCodec* codec = avcodec_find_encoder(AV_CODEC_ID_MPEG4);
    if (codec == nullptr)
    {
        throw UnknownSinkType("VideoSink: this FFmpeg build has no MPEG-4 encoder");
    }
    encoder = avcodec_alloc_context3(codec);
    encoder->width = static_cast<int>(config.width);
    encoder->height = static_cast<int>(config.height);
    encoder->time_base = AVRational{static_cast<int>(config.frameRateDenominator), static_cast<int>(config.frameRateNumerator)};
    encoder->framerate = AVRational{static_cast<int>(config.frameRateNumerator), static_cast<int>(config.frameRateDenominator)};
    encoder->pix_fmt = AV_PIX_FMT_YUV420P;
    encoder->bit_rate = static_cast<int64_t>(config.bitRate);
    encoder->gop_size = static_cast<int>(config.keyFrameInterval);
    encoder->max_b_frames = 0; /// A live stream: every packet can be shown as soon as it arrives.
    encoder->thread_count = 4;
    encoder->thread_type = FF_THREAD_SLICE;
    if (const int result = avcodec_open2(encoder, codec, nullptr); result < 0)
    {
        throw UnknownSinkType("VideoSink: cannot open the MPEG-4 encoder: {}", avError(result));
    }
    frame = av_frame_alloc();
    frame->format = encoder->pix_fmt;
    frame->width = encoder->width;
    frame->height = encoder->height;
    if (const int result = av_frame_get_buffer(frame, 0); result < 0)
    {
        throw UnknownSinkType("VideoSink: cannot allocate a frame: {}", avError(result));
    }
    packet = av_packet_alloc();
    scaler = sws_getContext(
        encoder->width,
        encoder->height,
        AV_PIX_FMT_RGB24,
        encoder->width,
        encoder->height,
        AV_PIX_FMT_YUV420P,
        SWS_BILINEAR,
        nullptr,
        nullptr,
        nullptr);
    if (const char* path = std::getenv("NES_VIDEO_SINK_TRACE"); path != nullptr) /// NOLINT(concurrency-mt-unsafe)
    {
        trace = std::fopen(path, "w"); /// NOLINT(cppcoreguidelines-owning-memory)
    }
    startOpener();
    encoderThread = std::jthread([this](const std::stop_token& stopToken) { encodeLoop(stopToken); });
    NES_INFO("VideoSink started: {}", *this);
}

void VideoSink::startOpener()
{
    if (opener.joinable())
    {
        opener.join();
    }
    opener = std::jthread([this](const std::stop_token&) { openOutput(); });
}

/// Runs on the opener thread: opening a listening URL blocks until a viewer connects (or the sink stops).
void VideoSink::openOutput()
{
    AVFormatContext* context = nullptr;
    if (const int result = avformat_alloc_output_context2(&context, nullptr, config.format.c_str(), config.url.c_str()); result < 0)
    {
        NES_ERROR("VideoSink: no muxer for format {}: {}", config.format, avError(result));
        return;
    }
    context->interrupt_callback = AVIOInterruptCB{.callback = interruptCallback, .opaque = &openState};
    AVStream* stream = avformat_new_stream(context, nullptr);
    avcodec_parameters_from_context(stream->codecpar, encoder);
    stream->time_base = encoder->time_base;
    if ((context->oformat->flags & AVFMT_NOFILE) == 0)
    {
        if (const int result = avio_open2(&context->pb, config.url.c_str(), AVIO_FLAG_WRITE, &context->interrupt_callback, nullptr);
            result < 0)
        {
            if (!openState.first)
            {
                NES_ERROR("VideoSink: cannot open {}: {}", config.url, avError(result));
            }
            avformat_free_context(context);
            return;
        }
    }
    if (const int result = avformat_write_header(context, nullptr); result < 0)
    {
        NES_ERROR("VideoSink: cannot write the header to {}: {}", config.url, avError(result));
        avio_closep(&context->pb);
        avformat_free_context(context);
        return;
    }
    const std::scoped_lock lock(mutex);
    openState.second = true;
    output = context;
    needKeyFrame = true;
    NES_INFO("VideoSink: writing to {}", config.url);
}

void VideoSink::execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pec)
{
    PRECONDITION(inputTupleBuffer, "Invalid input buffer in VideoSink.");
    auto currentBuffer = std::optional{inputTupleBuffer};
    while (currentBuffer)
    {
        bool accepted = false;
        {
            const std::scoped_lock lock(inputMutex);
            if (input.size() < inputCapacity)
            {
                input.push_back(*currentBuffer);
                accepted = true;
            }
        }
        if (!accepted)
        {
            /// The encoder (or the viewer behind it) is behind: retry the buffer later and let the sources pause.
            if (const auto retry = backpressureHandler.onFull(*currentBuffer, backpressureController))
            {
                pec.repeatTask(*retry, BACKPRESSURE_RETRY_INTERVAL);
            }
            return;
        }
        inputReady.notify_one();
        currentBuffer = backpressureHandler.onSuccess(*currentBuffer, backpressureController);
    }
}

void VideoSink::encodeLoop(const std::stop_token& stopToken)
{
    while (true)
    {
        TupleBuffer buffer;
        {
            std::unique_lock lock(inputMutex);
            inputReady.wait(lock, stopToken, [this] { return !input.empty() || inputClosed; });
            if (input.empty())
            {
                return; /// closed (stop) or a stop request, with nothing left
            }
            buffer = std::move(input.front());
            input.pop_front();
        }
        takeInOrder(buffer);
    }
}

void VideoSink::takeInOrder(const TupleBuffer& inputTupleBuffer)
{
    const std::scoped_lock lock(mutex);
    if (!origin)
    {
        origin = inputTupleBuffer.getOriginId();
    }
    if (inputTupleBuffer.getOriginId() != *origin)
    {
        NES_ERROR("VideoSink: expects the frames of one origin, but got origins {} and {}; dropping a buffer", *origin, inputTupleBuffer.getOriginId());
        return;
    }
    /// Restore the order of the sequence numbers: a sequence is complete once its last chunk and all chunks before it arrived.
    auto& sequence = pending[inputTupleBuffer.getSequenceNumber().getRawValue()];
    sequence.chunks.emplace(inputTupleBuffer.getChunkNumber().getRawValue(), inputTupleBuffer);
    if (inputTupleBuffer.isLastChunk())
    {
        sequence.lastChunk = inputTupleBuffer.getChunkNumber().getRawValue();
    }
    while (!pending.empty() && pending.begin()->first == nextSequence)
    {
        auto& next = pending.begin()->second;
        if (!next.lastChunk || next.chunks.size() != *next.lastChunk - ChunkNumber::INITIAL + 1)
        {
            break;
        }
        for (const auto& [chunk, buffer] : next.chunks)
        {
            encodeBuffer(buffer);
        }
        pending.erase(pending.begin());
        ++nextSequence;
    }
}

void VideoSink::encodeBuffer(const TupleBuffer& buffer)
{
    const auto* const rows = buffer.getAvailableMemoryArea<std::byte>().data();
    for (uint64_t row = 0; row < buffer.getNumberOfTuples(); ++row)
    {
        ++framesReceived;
        if (trace != nullptr)
        {
            /// NES_VIDEO_SINK_TRACE: when each frame (in order) reached the encoder, on the monotonic clock of the inference trace.
            std::fprintf(
                trace,
                "%lu %.6f\n",
                framesReceived,
                std::chrono::duration<double>(std::chrono::steady_clock::now().time_since_epoch()).count());
        }
        VariableSizedAccess access;
        std::memcpy(&access, rows + (row * tupleSize) + imageOffset, sizeof(access));
        const auto image = TupleBufferRef::loadAssociatedVarSizedValue(buffer, access);
        if (output == nullptr)
        {
            ++framesDropped;
            continue;
        }
        encodeFrame(image.data(), image.size());
    }
}

void VideoSink::encodeFrame(const std::byte* rgb, const size_t size)
{
    const size_t expected = static_cast<size_t>(config.width) * config.height * 3;
    if (size != expected)
    {
        NES_WARNING("VideoSink: dropping a frame of {} bytes, expected {} ({}x{} RGB24)", size, expected, config.width, config.height);
        ++framesDropped;
        return;
    }
    if (av_frame_make_writable(frame) < 0)
    {
        ++framesDropped;
        return;
    }
    const auto* const source = reinterpret_cast<const uint8_t*>(rgb);
    const int stride = static_cast<int>(config.width * 3);
    sws_scale(scaler, &source, &stride, 0, encoder->height, frame->data, frame->linesize);
    frame->pts = nextPts++;
    frame->pict_type = needKeyFrame ? AV_PICTURE_TYPE_I : AV_PICTURE_TYPE_NONE;
    needKeyFrame = false;
    if (const int result = avcodec_send_frame(encoder, frame); result < 0)
    {
        NES_WARNING("VideoSink: cannot encode a frame: {}", avError(result));
        ++framesDropped;
        return;
    }
    ++framesEncoded;
    writePackets();
}

void VideoSink::writePackets()
{
    while (avcodec_receive_packet(encoder, packet) == 0)
    {
        if (output == nullptr)
        {
            av_packet_unref(packet);
            continue;
        }
        av_packet_rescale_ts(packet, encoder->time_base, output->streams[0]->time_base);
        packet->stream_index = 0;
        if (const int result = av_interleaved_write_frame(output, packet); result < 0)
        {
            /// The viewer is gone: wait for the next one.
            NES_INFO("VideoSink: the viewer disconnected ({}), waiting for the next one", avError(result));
            closeOutput(false);
            if (!openState.first)
            {
                startOpener();
            }
        }
        av_packet_unref(packet);
    }
}

void VideoSink::closeOutput(const bool writeTrailer)
{
    if (output == nullptr)
    {
        return;
    }
    if (writeTrailer)
    {
        av_write_trailer(output);
    }
    if ((output->oformat->flags & AVFMT_NOFILE) == 0)
    {
        avio_closep(&output->pb);
    }
    avformat_free_context(output);
    output = nullptr;
    openState.second = false;
}

void VideoSink::stop(PipelineExecutionContext&)
{
    INVARIANT(backpressureHandler.empty(), "VideoSink: buffers wait for a retry at stop");
    /// The encoder thread encodes what is queued, then ends.
    {
        const std::scoped_lock lock(inputMutex);
        inputClosed = true;
    }
    inputReady.notify_all();
    if (encoderThread.joinable())
    {
        encoderThread.join();
    }
    /// A viewer that never connected must not keep the query from ending.
    openState.first = true;
    if (opener.joinable())
    {
        opener.join();
    }
    const std::scoped_lock lock(mutex);
    /// Sequences that never completed (e.g. a hard stop) are written in order as far as they arrived.
    for (const auto& [sequenceNumber, sequence] : pending)
    {
        for (const auto& [chunk, buffer] : sequence.chunks)
        {
            encodeBuffer(buffer);
        }
    }
    pending.clear();
    if (encoder != nullptr)
    {
        avcodec_send_frame(encoder, nullptr);
        writePackets();
    }
    closeOutput(true);
    if (trace != nullptr)
    {
        std::fclose(trace); /// NOLINT(cppcoreguidelines-owning-memory)
        trace = nullptr;
    }
    NES_INFO("VideoSink completed: {} frames received, {} encoded, {} dropped", framesReceived, framesEncoded, framesDropped);
}

std::ostream& VideoSink::toString(std::ostream& os) const
{
    return os << "VideoSink(url: " << config.url << ", format: " << config.format << ", " << config.width << "x" << config.height
              << ", " << config.frameRateNumerator << "/" << config.frameRateDenominator << " fps)";
}

}
