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
#include <cstddef>
#include <cstdint>
#include <expected>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Util/Logger/Formatter.hpp>
#include <BackpressureChannel.hpp>
#include <ErrorHandling.hpp>
#include <PipelineExecutionContext.hpp>

struct AVCodecContext;
struct AVFormatContext;
struct AVFrame;
struct AVPacket;
struct SwsContext;

namespace NES
{

struct VideoSinkConfig
{
    /// Where the video goes: a file path, or a network URL of FFmpeg, e.g. tcp://0.0.0.0:9999?listen=1 (a viewer connects with
    /// `ffplay tcp://HOST:9999`).
    std::string url;
    /// The container format, e.g. mpegts (streams) or matroska (files).
    std::string format;
    uint32_t width{};
    uint32_t height{};
    uint32_t frameRateNumerator{};
    uint32_t frameRateDenominator{};
    uint64_t bitRate{};
    /// Frames between key frames: a viewer that connects waits at most this long for a picture.
    uint32_t keyFrameInterval{};
    static std::expected<VideoSinkConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// Encodes the frames of a query as a video (MPEG-4 Part 2) and writes it to a file or streams it to a viewer.
///
/// The sink takes NATIVE buffers. Its first VARSIZED field is the frame: WIDTH x HEIGHT pixels in RGB24, row by row. Worker
/// threads hand buffers over in any order; the sink restores the order of the query's sequence numbers (and chunk numbers),
/// so the video shows the frames in the order of the input. The sink expects one origin.
///
/// For a network URL that listens (e.g. tcp://...?listen=1), a background thread waits for a viewer. Frames that come while
/// no viewer is connected are dropped; a new viewer starts with a key frame. When the viewer disconnects, the sink waits for
/// the next one. Writing to a slow viewer blocks the sink, which backpressures the query.
class VideoSink final : public Sink
{
public:
    static constexpr std::string_view NAME = "Video";

    VideoSink(BackpressureController backpressureController, const VideoSinkConfig& config, const SinkDescriptor& sinkDescriptor);
    ~VideoSink() override;
    VideoSink(const VideoSink&) = delete;
    VideoSink& operator=(const VideoSink&) = delete;
    VideoSink(VideoSink&&) = delete;
    VideoSink& operator=(VideoSink&&) = delete;

    void start(PipelineExecutionContext&) override;
    void stop(PipelineExecutionContext&) override;
    void execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext&) override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    std::ostream& toString(std::ostream& os) const override;

private:
    struct PendingSequence
    {
        std::map<uint64_t, TupleBuffer> chunks;
        std::optional<uint64_t> lastChunk;
    };

    /// Expects `mutex` to be held.
    void encodeBuffer(const TupleBuffer& buffer);
    void encodeFrame(const std::byte* rgb, size_t size);
    void writePackets();
    void closeOutput(bool writeTrailer);
    void startOpener();
    void openOutput();

    VideoSinkConfig config;
    size_t tupleSize{0};
    size_t imageOffset{0};

    std::mutex mutex;
    std::optional<OriginId> origin;
    uint64_t nextSequence;
    std::map<uint64_t, PendingSequence> pending;

    AVCodecContext* encoder{nullptr};
    AVFrame* frame{nullptr};
    AVPacket* packet{nullptr};
    SwsContext* scaler{nullptr};
    int64_t nextPts{0};

    /// The output, set by the opener thread once the file is open or a viewer connected.
    AVFormatContext* output{nullptr};
    bool needKeyFrame{true};
    /// first: the sink stops (abort a blocking open); second: the output is open (writes must not abort).
    std::pair<std::atomic_bool, std::atomic_bool> openState{false, false};
    std::jthread opener;

    uint64_t framesReceived{0};
    uint64_t framesEncoded{0};
    uint64_t framesDropped{0};
};

}

FMT_OSTREAM(NES::VideoSink);
