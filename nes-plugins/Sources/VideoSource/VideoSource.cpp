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

#include <VideoSource.hpp>

#include <algorithm>
#include <array>
#include <charconv>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>

extern "C" {
#include <libavcodec/avcodec.h>
#include <libavformat/avformat.h>
#include <libavutil/avutil.h>
#include <libavutil/dict.h>
#include <libavutil/error.h>
#include <libavutil/imgutils.h>
#include <libavutil/mathematics.h>
#include <libavutil/pixfmt.h>
#include <libavutil/rational.h>
#include <libswscale/swscale.h>
}

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <DataTypes/DataType.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::optional<std::string>> URL{
    Identifier::parse("URL"),
    "The video file or stream to read: a path or a URL that ffmpeg opens (rtsp://, rtmp://, udp://, tcp://, http://, ...).",
    [](const ConfigLiteral& literal) -> std::expected<std::optional<std::string>, Exception>
    {
        if (std::holds_alternative<std::monostate>(literal))
        {
            return std::nullopt;
        }
        return NES::tryGetOr<std::string>(literal, expectedType<std::string>());
    }};

const ConfigField<std::string> FORMAT{
    Identifier::parse("FORMAT"),
    "The container format of the input, as an ffmpeg demuxer name (e.g. nut, mp4, matroska); empty probes the input. "
    "Naming it saves the probing, which over a stream otherwise waits for data.",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<std::string> OPTIONS{
    Identifier::parse("OPTIONS"),
    "ffmpeg options for opening the input: key=value pairs separated by ';', for example "
    "'probesize=32;analyzeduration=0;fflags=nobuffer' to start a live stream without a probing delay.",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<std::string> PTS_TIME_BASE{
    Identifier::parse("PTS_TIME_BASE"),
    "The time base of the PTS field as num/den, e.g. 1/30: PTS is rescaled exactly from the stream's time base into it. "
    "Empty keeps the stream's time base.",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{}};

const ConfigField<std::string> PIXEL_FORMAT{
    Identifier::parse("PIXEL_FORMAT"),
    "The pixel format of the IMAGE field: rgb24, bgr24 or gray.",
    [](const ConfigLiteral& literal) { return NES::tryGetOr<std::string>(literal, expectedType<std::string>()); },
    std::string{"rgb24"}};

const ConfigField<uint32_t> WIDTH{
    Identifier::parse("WIDTH"),
    "The width of the IMAGE field in pixels; 0 keeps the video's width, or its aspect ratio if HEIGHT is set.",
    [](const ConfigLiteral& literal)
    { return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>()).and_then(narrowConfigValue<int64_t, uint32_t>); },
    0};

const ConfigField<uint32_t> HEIGHT{
    Identifier::parse("HEIGHT"),
    "The height of the IMAGE field in pixels; 0 keeps the video's height, or its aspect ratio if WIDTH is set.",
    [](const ConfigLiteral& literal)
    { return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>()).and_then(narrowConfigValue<int64_t, uint32_t>); },
    0};

const ConfigField<uint32_t> EVERY_NTH{
    Identifier::parse("EVERY_NTH"),
    "Emit every n-th decoded frame (1: every frame).",
    [](const ConfigLiteral& literal)
    { return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>()).and_then(narrowConfigValue<int64_t, uint32_t, 1000000, 1>); },
    1};

const ConfigField<uint32_t> DECODER_THREADS{
    Identifier::parse("DECODER_THREADS"),
    "The number of decoder threads; 0 lets ffmpeg choose.",
    [](const ConfigLiteral& literal)
    { return NES::tryGetOr<int64_t>(literal, expectedType<int64_t>()).and_then(narrowConfigValue<int64_t, uint32_t, 256, 0>); },
    1};

/// NOLINTEND(bugprone-throwing-static-initialization)

/// Parses OPTIONS into an ffmpeg dictionary; the caller frees it with av_dict_free.
std::expected<AVDictionary*, int> parseOptions(const std::string& options)
{
    AVDictionary* dictionary = nullptr;
    if (options.empty())
    {
        return dictionary;
    }
    if (const auto error = av_dict_parse_string(&dictionary, options.c_str(), "=", ";", 0); error < 0)
    {
        av_dict_free(&dictionary);
        return std::unexpected{error};
    }
    return dictionary;
}

/// Parses a time base "num/den" with positive integers; nullopt if it is not one.
std::optional<AVRational> parseTimeBase(const std::string& text)
{
    const auto slash = text.find('/');
    if (slash == std::string::npos || slash == 0 || slash + 1 == text.size())
    {
        return std::nullopt;
    }
    const auto parsePositive = [](const std::string_view digits) -> std::optional<int>
    {
        int value = 0;
        const auto* const first = std::to_address(digits.begin());
        const auto* const last = std::to_address(digits.end());
        const auto [end, error] = std::from_chars(first, last, value);
        if (error != std::errc{} || end != last || value <= 0)
        {
            return std::nullopt;
        }
        return value;
    };
    const std::string_view view{text};
    const auto num = parsePositive(view.substr(0, slash));
    const auto den = parsePositive(view.substr(slash + 1));
    if (!num.has_value() || !den.has_value())
    {
        return std::nullopt;
    }
    return AVRational{.num = *num, .den = *den};
}

std::string describe(const int error)
{
    std::array<char, AV_ERROR_MAX_STRING_SIZE> text{};
    av_strerror(error, text.data(), text.size());
    return std::string{text.data()};
}

/// ffmpeg calls this while it blocks (open, read); a non-zero result makes the call return AVERROR_EXIT.
int interruptCallback(void* opaque)
{
    const auto* const stopToken = *static_cast<const std::stop_token* const*>(opaque);
    return stopToken != nullptr && stopToken->stop_requested() ? 1 : 0;
}

bool isInteger(const DataType& type)
{
    return type.isInteger();
}

template <typename T>
void storeInteger(std::byte* address, const DataType::Type type, const T value)
{
    switch (type)
    {
        case DataType::Type::INT8: {
            const auto v = static_cast<int8_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::INT16: {
            const auto v = static_cast<int16_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::INT32: {
            const auto v = static_cast<int32_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::INT64: {
            const auto v = static_cast<int64_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::UINT8: {
            const auto v = static_cast<uint8_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::UINT16: {
            const auto v = static_cast<uint16_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::UINT32: {
            const auto v = static_cast<uint32_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        case DataType::Type::UINT64: {
            const auto v = static_cast<uint64_t>(value);
            std::memcpy(address, &v, sizeof(v));
            return;
        }
        default:
            INVARIANT(false, "VideoSource: not an integer type");
    }
}
}

Schema<QualifiedErasedConfigField, Ordered> VideoSource::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("VIDEO_SOURCE"), URL, FORMAT, OPTIONS, PTS_TIME_BASE, PIXEL_FORMAT, WIDTH, HEIGHT, EVERY_NTH, DECODER_THREADS);
}

std::expected<VideoSourceConfig, Exception> VideoSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    const auto url = config.get(URL);
    if (!url.has_value() || url->empty())
    {
        return std::unexpected{InvalidConfigParameter("VideoSource: Missing required parameter: URL")};
    }
    const auto pixelFormat = config.get(PIXEL_FORMAT);
    if (pixelFormat != "rgb24" && pixelFormat != "bgr24" && pixelFormat != "gray")
    {
        return std::unexpected{InvalidConfigParameter("VideoSource: PIXEL_FORMAT must be rgb24, bgr24 or gray, not '{}'", pixelFormat)};
    }
    const auto format = config.get(FORMAT);
    if (!format.empty() && av_find_input_format(format.c_str()) == nullptr)
    {
        return std::unexpected{InvalidConfigParameter("VideoSource: FORMAT '{}' is not a container format that ffmpeg reads", format)};
    }
    const auto options = config.get(OPTIONS);
    const auto parsedOptions = parseOptions(options);
    if (!parsedOptions.has_value())
    {
        return std::unexpected{InvalidConfigParameter(
            "VideoSource: OPTIONS must be key=value pairs separated by ';', but '{}' is not: {}",
            options,
            describe(parsedOptions.error()))};
    }
    AVDictionary* dictionary = *parsedOptions;
    av_dict_free(&dictionary);
    const auto ptsTimeBaseText = config.get(PTS_TIME_BASE);
    AVRational ptsTimeBase{.num = 0, .den = 0};
    if (!ptsTimeBaseText.empty())
    {
        const auto parsed = parseTimeBase(ptsTimeBaseText);
        if (!parsed.has_value())
        {
            return std::unexpected{InvalidConfigParameter(
                "VideoSource: PTS_TIME_BASE must be num/den with positive integers, e.g. 1/30, not '{}'", ptsTimeBaseText)};
        }
        ptsTimeBase = *parsed;
    }
    return VideoSourceConfig{
        .url = *url,
        .format = format,
        .options = options,
        .ptsTimeBaseNum = ptsTimeBase.num,
        .ptsTimeBaseDen = ptsTimeBase.den,
        .pixelFormat = pixelFormat,
        .width = config.get(WIDTH),
        .height = config.get(HEIGHT),
        .everyNth = config.get(EVERY_NTH),
        .decoderThreads = config.get(DECODER_THREADS)};
}

VideoSource::VideoSource(const VideoSourceConfig& config, const SourceDescriptor& descriptor) : config(config)
{
    if (descriptor.getInputFormatType() != Identifier::parse("NATIVE"))
    {
        throw InvalidConfigParameter(
            "VideoSource writes its tuples itself: declare the physical source with the NATIVE format, not {}",
            descriptor.getInputFormatType());
    }
    for (const auto& field : descriptor.getSchema())
    {
        const Identifier& name = field.getFullyQualifiedName();
        const auto& type = field.getDataType();
        std::optional<Column> column;
        if (name == Identifier::parse("FRAME") && isInteger(type))
        {
            column = Column::Frame;
        }
        else if (name == Identifier::parse("TS") && isInteger(type))
        {
            column = Column::Ts;
        }
        else if (name == Identifier::parse("PTS") && isInteger(type))
        {
            column = Column::Pts;
        }
        else if (name == Identifier::parse("WIDTH") && isInteger(type))
        {
            column = Column::Width;
        }
        else if (name == Identifier::parse("HEIGHT") && isInteger(type))
        {
            column = Column::Height;
        }
        else if (name == Identifier::parse("IMAGE") && type.type == DataType::Type::VARSIZED)
        {
            column = Column::Image;
        }
        if (!column.has_value())
        {
            throw InvalidConfigParameter(
                "VideoSource: field {} ({}) is none of FRAME, TS, PTS, WIDTH, HEIGHT (integers) and IMAGE (VARSIZED)", name, type);
        }
        fields.push_back(Field{.column = *column, .type = type, .offset = tupleSize});
        tupleSize += type.getSizeInBytesWithNull();
        hasImageColumn = hasImageColumn || *column == Column::Image;
    }
    if (config.pixelFormat == "gray")
    {
        outputFormat = AV_PIX_FMT_GRAY8;
        channels = 1;
    }
    else
    {
        outputFormat = config.pixelFormat == "bgr24" ? AV_PIX_FMT_BGR24 : AV_PIX_FMT_RGB24;
        channels = 3;
    }
}

VideoSource::~VideoSource()
{
    close();
}

void VideoSource::open(std::shared_ptr<AbstractBufferProvider> provider)
{
    bufferProvider = std::move(provider);
    if (tupleSize == 0 || bufferProvider->getBufferSize() < tupleSize)
    {
        throw InvalidConfigParameter("VideoSource: a tuple has {} bytes, but a buffer {}", tupleSize, bufferProvider->getBufferSize());
    }

    formatContext = avformat_alloc_context();
    formatContext->interrupt_callback.callback = &interruptCallback;
    formatContext->interrupt_callback.opaque = static_cast<void*>(&activeStopToken);
    const AVInputFormat* inputFormat = nullptr;
    if (!config.format.empty())
    {
        inputFormat = av_find_input_format(config.format.c_str());
        if (inputFormat == nullptr)
        {
            throw CannotOpenSource("VideoSource: ffmpeg has no demuxer for the format {}", config.format);
        }
    }
    auto parsedOptions = parseOptions(config.options);
    if (!parsedOptions.has_value())
    {
        throw CannotOpenSource("VideoSource: cannot parse the OPTIONS '{}': {}", config.options, describe(parsedOptions.error()));
    }
    AVDictionary* options = *parsedOptions;
    const auto opened = avformat_open_input(&formatContext, config.url.c_str(), inputFormat, &options);
    /// avformat_open_input leaves the options that nothing consumed in the dictionary.
    for (const AVDictionaryEntry* entry = av_dict_get(options, "", nullptr, AV_DICT_IGNORE_SUFFIX); entry != nullptr;
         entry = av_dict_get(options, "", entry, AV_DICT_IGNORE_SUFFIX))
    {
        NES_WARNING("VideoSource: ffmpeg did not use the option {}={} for {}", entry->key, entry->value, config.url);
    }
    av_dict_free(&options);
    if (opened < 0)
    {
        formatContext = nullptr;
        throw CannotOpenSource("VideoSource: cannot open {}: {}", config.url, describe(opened));
    }
    if (const auto error = avformat_find_stream_info(formatContext, nullptr); error < 0)
    {
        throw CannotOpenSource("VideoSource: cannot read the streams of {}: {}", config.url, describe(error));
    }
    const AVCodec* decoder = nullptr;
    streamIndex = av_find_best_stream(formatContext, AVMEDIA_TYPE_VIDEO, -1, -1, &decoder, 0);
    if (streamIndex < 0 || decoder == nullptr)
    {
        throw CannotOpenSource("VideoSource: {} has no video stream that ffmpeg can decode: {}", config.url, describe(streamIndex));
    }
    codecContext = avcodec_alloc_context3(decoder);
    if (const auto error = avcodec_parameters_to_context(codecContext, formatContext->streams[streamIndex]->codecpar); error < 0)
    {
        throw CannotOpenSource("VideoSource: cannot set up the decoder for {}: {}", config.url, describe(error));
    }
    codecContext->thread_count = static_cast<int>(config.decoderThreads);
    if (const auto error = avcodec_open2(codecContext, decoder, nullptr); error < 0)
    {
        throw CannotOpenSource("VideoSource: cannot open the {} decoder for {}: {}", decoder->name, config.url, describe(error));
    }
    packet = av_packet_alloc();
    frame = av_frame_alloc();

    const auto sourceWidth = static_cast<uint32_t>(codecContext->width);
    const auto sourceHeight = static_cast<uint32_t>(codecContext->height);
    outputWidth = config.width;
    outputHeight = config.height;
    if (outputWidth == 0 && outputHeight == 0)
    {
        outputWidth = sourceWidth;
        outputHeight = sourceHeight;
    }
    else if (outputWidth == 0)
    {
        outputWidth
            = std::max<uint32_t>(1, static_cast<uint32_t>(uint64_t{sourceWidth} * outputHeight / std::max<uint32_t>(1, sourceHeight)));
    }
    else if (outputHeight == 0)
    {
        outputHeight
            = std::max<uint32_t>(1, static_cast<uint32_t>(uint64_t{sourceHeight} * outputWidth / std::max<uint32_t>(1, sourceWidth)));
    }
    NES_DEBUG(
        "VideoSource opened {}: {} {}x{}, emitting {} {}x{}",
        config.url,
        decoder->name,
        sourceWidth,
        sourceHeight,
        config.pixelFormat,
        outputWidth,
        outputHeight);
}

void VideoSource::close()
{
    if (scaler != nullptr)
    {
        sws_freeContext(scaler);
        scaler = nullptr;
    }
    if (frame != nullptr)
    {
        av_frame_free(&frame);
    }
    if (packet != nullptr)
    {
        av_packet_free(&packet);
    }
    if (codecContext != nullptr)
    {
        avcodec_free_context(&codecContext);
    }
    if (formatContext != nullptr)
    {
        avformat_close_input(&formatContext);
    }
}

Source::FillTupleBufferResult VideoSource::fillTupleBuffer(TupleBuffer& /*tupleBuffer*/, const std::stop_token& /*stopToken*/)
{
    throw NotImplemented("VideoSource provides its own buffers (nextBuffer)");
}

/// NOLINTNEXTLINE(readability-function-cognitive-complexity) ffmpeg's receive/send loop: every call has its own error and retry case
bool VideoSource::decodeNextFrame(const std::stop_token& stopToken)
{
    activeStopToken = &stopToken;
    while (!finished && !stopToken.stop_requested())
    {
        /// Frames the decoder has ready come first.
        const auto received = avcodec_receive_frame(codecContext, frame);
        if (received == 0)
        {
            const auto index = decodedFrames++;
            if (index % config.everyNth != 0)
            {
                av_frame_unref(frame);
                continue;
            }
            currentFrame = index;
            const auto timestamp = frame->pts != AV_NOPTS_VALUE ? frame->pts : frame->best_effort_timestamp;
            const auto timeBase = formatContext->streams[streamIndex]->time_base;
            /// Without timestamps in the stream, PTS counts the decoded frames.
            currentPts = timestamp != AV_NOPTS_VALUE ? timestamp : static_cast<int64_t>(index);
            if (timestamp != AV_NOPTS_VALUE && config.ptsTimeBaseDen != 0)
            {
                currentPts = av_rescale_q(
                    timestamp,
                    timeBase,
                    AVRational{.num = static_cast<int>(config.ptsTimeBaseNum), .den = static_cast<int>(config.ptsTimeBaseDen)});
            }
            if (timestamp != AV_NOPTS_VALUE)
            {
                currentTimestampMs = av_rescale_q(timestamp, timeBase, AVRational{1, 1000});
            }
            else
            {
                const auto rate = av_guess_frame_rate(formatContext, formatContext->streams[streamIndex], frame);
                currentTimestampMs = rate.num > 0 ? av_rescale_q(static_cast<int64_t>(index), av_inv_q(rate), AVRational{1, 1000}) : 0;
            }
            activeStopToken = nullptr;
            return true;
        }
        if (received == AVERROR_EOF)
        {
            finished = true;
            break;
        }
        if (received != AVERROR(EAGAIN))
        {
            throw CannotReadFromSource("VideoSource: decoding {} failed: {}", config.url, describe(received));
        }
        if (draining)
        {
            finished = true;
            break;
        }
        /// The decoder needs input.
        const auto read = av_read_frame(formatContext, packet);
        if (read == AVERROR_EOF)
        {
            draining = true;
            avcodec_send_packet(codecContext, nullptr);
            continue;
        }
        if (read < 0)
        {
            if (stopToken.stop_requested())
            {
                break;
            }
            throw CannotReadFromSource("VideoSource: reading {} failed: {}", config.url, describe(read));
        }
        if (packet->stream_index == streamIndex)
        {
            const auto sent = avcodec_send_packet(codecContext, packet);
            if (sent < 0 && sent != AVERROR(EAGAIN))
            {
                av_packet_unref(packet);
                throw CannotReadFromSource("VideoSource: decoding {} failed: {}", config.url, describe(sent));
            }
        }
        av_packet_unref(packet);
    }
    activeStopToken = nullptr;
    return false;
}

void VideoSource::writeTuple(TupleBuffer& buffer, const uint64_t tupleIndex, std::optional<TupleBuffer> image)
{
    auto* const tuple = buffer.getAvailableMemoryArea().data() + (tupleIndex * tupleSize);
    for (const auto& field : fields)
    {
        auto* address = tuple + field.offset;
        if (field.type.nullable)
        {
            *address = std::byte{0};
            ++address;
        }
        switch (field.column)
        {
            case Column::Frame:
                storeInteger(address, field.type.type, currentFrame);
                break;
            case Column::Ts:
                storeInteger(address, field.type.type, currentTimestampMs);
                break;
            case Column::Pts:
                storeInteger(address, field.type.type, currentPts);
                break;
            case Column::Width:
                storeInteger(address, field.type.type, outputWidth);
                break;
            case Column::Height:
                storeInteger(address, field.type.type, outputHeight);
                break;
            case Column::Image: {
                const auto rowBytes = static_cast<uint64_t>(outputWidth) * channels;
                const auto imageBytes = rowBytes * outputHeight;
                auto& child = image;
                INVARIANT(child.has_value(), "VideoSource: the frame's image buffer was not allocated");
                scaler = sws_getCachedContext(
                    scaler,
                    frame->width,
                    frame->height,
                    static_cast<AVPixelFormat>(frame->format),
                    static_cast<int>(outputWidth),
                    static_cast<int>(outputHeight),
                    static_cast<AVPixelFormat>(outputFormat),
                    SWS_BILINEAR,
                    nullptr,
                    nullptr,
                    nullptr);
                if (scaler == nullptr)
                {
                    throw CannotReadFromSource("VideoSource: cannot convert the frames of {} to {}", config.url, config.pixelFormat);
                }
                std::array<uint8_t*, 4> destination{child->getAvailableMemoryArea<uint8_t>().data(), nullptr, nullptr, nullptr};
                std::array<int, 4> destinationStride{static_cast<int>(rowBytes), 0, 0, 0};
                sws_scale(scaler, frame->data, frame->linesize, 0, frame->height, destination.data(), destinationStride.data());
                const auto index = buffer.storeChildBuffer(*child);
                const VariableSizedAccess access{index, VariableSizedAccess::Offset{0}, VariableSizedAccess::Size{imageBytes}};
                std::memcpy(address, &access, sizeof(access));
                break;
            }
        }
    }
    av_frame_unref(frame);
}

std::optional<TupleBuffer> VideoSource::nextBuffer(const std::stop_token& stopToken)
{
    if (!decodeNextFrame(stopToken))
    {
        return std::nullopt;
    }
    /// One frame per buffer: a frame is large, and a live stream must not wait for the next frames before it is emitted.
    std::optional<TupleBuffer> buffer;
    while (!buffer.has_value())
    {
        if (stopToken.stop_requested())
        {
            return std::nullopt;
        }
        buffer = bufferProvider->getBufferWithTimeout(std::chrono::milliseconds(25));
    }
    /// The image goes into an unpooled child buffer, from the budget that the queries' own unpooled allocations (e.g. the
    /// results of image functions) share. A file decodes faster than queries take the frames, so the source bounds the
    /// frames in flight: it keeps a reference to every image it emitted until the queries have released theirs, and
    /// waits while MAX_FRAMES_IN_FLIGHT are out. It also waits, instead of failing the query, while the budget is used up.
    std::optional<TupleBuffer> image;
    if (hasImageColumn)
    {
        while (true)
        {
            std::erase_if(framesInFlight, [](const TupleBuffer& frame) { return frame.getReferenceCounter() == 1; });
            if (framesInFlight.size() < MAX_FRAMES_IN_FLIGHT)
            {
                break;
            }
            if (stopToken.stop_requested())
            {
                return std::nullopt;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        const auto imageBytes = static_cast<uint64_t>(outputWidth) * channels * outputHeight;
        while (!(image = bufferProvider->getUnpooledBuffer(imageBytes)).has_value())
        {
            if (stopToken.stop_requested())
            {
                return std::nullopt;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        framesInFlight.push_back(*image);
    }
    writeTuple(*buffer, 0, std::move(image));
    buffer->setNumberOfTuples(1);
    return buffer;
}

std::ostream& VideoSource::toString(std::ostream& str) const
{
    str << "\nVideoSource(";
    str << "\n  url: " << config.url;
    str << "\n  format: " << (config.format.empty() ? "probe" : config.format);
    str << "\n  options: " << config.options;
    if (config.ptsTimeBaseDen != 0)
    {
        str << "\n  ptsTimeBase: " << config.ptsTimeBaseNum << "/" << config.ptsTimeBaseDen;
    }
    str << "\n  pixelFormat: " << config.pixelFormat;
    str << "\n  size: " << config.width << "x" << config.height;
    str << "\n  everyNth: " << config.everyNth;
    str << ")\n";
    return str;
}

}
