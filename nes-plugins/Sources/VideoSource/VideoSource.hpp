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

#include <cstddef>
#include <cstdint>
#include <deque>
#include <expected>
#include <memory>
#include <optional>
#include <ostream>
#include <stop_token>
#include <string>
#include <string_view>
#include <vector>

#include <Configurations/InstantiatedConfigValue.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>

struct AVFormatContext;
struct AVCodecContext;
struct AVPacket;
struct AVFrame;
struct SwsContext;

namespace NES
{

struct VideoSourceConfig
{
    /// What ffmpeg opens: a file path or a stream URL (rtsp://, rtmp://, udp://, tcp://, http(s):// with HLS, ...).
    std::string url;
    /// The container format, e.g. "nut" (a demuxer name of av_find_input_format); empty lets ffmpeg probe the input.
    std::string format;
    /// ffmpeg options for opening the input, "key=value" pairs separated by ';',
    /// e.g. "probesize=32;analyzeduration=0;fflags=nobuffer"; empty for none.
    std::string options;
    /// The time base of the PTS field as num/den, e.g. {1, 30}; {0, 0} keeps the stream's own time base.
    int64_t ptsTimeBaseNum{};
    int64_t ptsTimeBaseDen{};
    /// The pixel format of the IMAGE field: "rgb24", "bgr24" or "gray".
    std::string pixelFormat;
    /// The size of the IMAGE field; 0 keeps the size of the video (both 0) or its aspect ratio (one 0).
    uint32_t width{};
    uint32_t height{};
    /// Emit every n-th decoded frame.
    uint32_t everyNth{};
    /// Decoder threads; 0 lets ffmpeg choose.
    uint32_t decoderThreads{};

    static std::expected<VideoSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// Decodes a video file or stream with ffmpeg and emits one tuple per frame, in the NATIVE format (the source writes the
/// tuples; no input formatter). The logical source declares any of these fields, by name and in any order:
///   FRAME   integer   the number of the decoded frame, from 0 (counts skipped frames too, see EVERY_NTH)
///   TS      integer   the frame's presentation time in ms, from the stream's timestamps (event time for windows)
///   PTS     integer   the frame's presentation timestamp, without rounding to ms: in the stream's time base, or rescaled
///                     into PTS_TIME_BASE. A producer that writes pts = frame id in a time base of 1/fps gets its frame id
///                     back with PTS_TIME_BASE 1/fps, also when the container stores another time base (NUT stores 1/fps
///                     as at least 1/48000, e.g. 1/61440 with pts = frame id * 2048 for 30 fps).
///   WIDTH   integer   the width of IMAGE in pixels
///   HEIGHT  integer   the height of IMAGE in pixels
///   IMAGE   VARSIZED  the pixels, row after row, without padding: HEIGHT * WIDTH * channels bytes
/// A stream URL makes an unbounded source, which ends when the query stops.
class VideoSource : public Source
{
public:
    static constexpr std::string_view NAME = "Video";

    VideoSource(const VideoSourceConfig& config, const SourceDescriptor& descriptor);
    ~VideoSource() override;

    VideoSource(const VideoSource&) = delete;
    VideoSource& operator=(const VideoSource&) = delete;
    VideoSource(VideoSource&&) = delete;
    VideoSource& operator=(VideoSource&&) = delete;

    void open(std::shared_ptr<AbstractBufferProvider> bufferProvider) override;
    void close() override;

    FillTupleBufferResult fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken) override;

    [[nodiscard]] bool providesBuffers() const override { return true; }

    std::optional<TupleBuffer> nextBuffer(const std::stop_token& stopToken) override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    [[nodiscard]] std::ostream& toString(std::ostream& str) const override;

private:
    enum class Column : uint8_t
    {
        Frame,
        Ts,
        Pts,
        Width,
        Height,
        Image
    };

    struct Field
    {
        Column column;
        DataType type;
        uint64_t offset;
    };

    /// Reads packets and decodes until a frame to emit is in `frame`; false at the end of the video.
    bool decodeNextFrame(const std::stop_token& stopToken);
    void writeTuple(TupleBuffer& buffer, uint64_t tupleIndex, std::optional<TupleBuffer> image);

    VideoSourceConfig config;
    std::vector<Field> fields;
    uint64_t tupleSize = 0;
    bool hasImageColumn = false;
    /// The images of the frames that the queries still hold (see nextBuffer).
    static constexpr size_t MAX_FRAMES_IN_FLIGHT = 16;
    std::deque<TupleBuffer> framesInFlight;
    std::shared_ptr<AbstractBufferProvider> bufferProvider;

    AVFormatContext* formatContext = nullptr;
    AVCodecContext* codecContext = nullptr;
    AVPacket* packet = nullptr;
    AVFrame* frame = nullptr;
    SwsContext* scaler = nullptr;
    int streamIndex = -1;
    int outputFormat = -1;
    uint64_t channels = 3;
    uint32_t outputWidth = 0;
    uint32_t outputHeight = 0;
    uint64_t decodedFrames = 0;
    uint64_t currentFrame = 0;
    int64_t currentTimestampMs = 0;
    int64_t currentPts = 0;
    bool draining = false;
    bool finished = false;
    /// Set while a read may block, so that ffmpeg's interrupt callback can see a stop request.
    const std::stop_token* activeStopToken = nullptr;
};

}
