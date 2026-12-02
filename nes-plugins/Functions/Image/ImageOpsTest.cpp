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

/// Tests of the native image operations behind the IMAGE_* functions: each operation on small synthetic images
/// (header handling, clamping, origin), a synthetic scene that has nothing to do with Pong, and golden frames rendered
/// by the Pong demo (`pong.py golden`), raw and after an MJPEG round trip, through the same chain that the demo's
/// query Q1a runs. The SQL surface is covered by the systests in nes-systests/function/image.

#include <Image/ImageOps.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <random>
#include <ratio>
#include <span>
#include <sstream>
#include <string>
#include <vector>

#include <zlib.h>
#include <gtest/gtest.h>
#include <opencv2/core.hpp>
#include <opencv2/core/hal/interface.h>
#include <opencv2/core/mat.hpp>
#include <opencv2/core/matx.hpp>
#include <opencv2/imgproc.hpp>

namespace NES::Image
{
/// The tests are made of pixel values, image sizes and expected positions.
/// NOLINTBEGIN(readability-magic-numbers, cppcoreguidelines-pro-bounds-avoid-unchecked-container-access)
namespace
{
using Bytes = std::vector<int8_t>;

Bytes fromRawImage(const void* raw, uint64_t rawSize, int64_t width, int64_t height, Format format)
{
    const auto* bytes = static_cast<const int8_t*>(raw);
    Bytes out(fromRawSize(rawSize, width, height, static_cast<int64_t>(format)));
    out.resize(fromRaw(bytes, rawSize, width, height, static_cast<int64_t>(format), out.data()));
    return out;
}

Bytes fromMat(const cv::Mat& mat, Format format)
{
    return fromRawImage(mat.data, mat.total() * mat.elemSize(), mat.cols, mat.rows, format);
}

Bytes cropImage(const Bytes& img, const Rect& rect)
{
    Bytes out(cropSize(img.data(), img.size(), rect));
    out.resize(crop(img.data(), img.size(), rect, out.data()));
    return out;
}

Bytes hsvImage(const Bytes& img)
{
    Bytes out(sameSize(img.data(), img.size()));
    out.resize(bgrToHsv(img.data(), img.size(), out.data()));
    return out;
}

Bytes maskImage(const Bytes& img, const Bounds& bounds)
{
    Bytes out(inRangeSize(img.data(), img.size()));
    out.resize(inRange(img.data(), img.size(), bounds, out.data()));
    return out;
}

Bytes openImage(const Bytes& img, int64_t kernel)
{
    Bytes out(sameSize(img.data(), img.size()));
    out.resize(morphOpen(img.data(), img.size(), kernel, out.data()));
    return out;
}

Header headerOf(const Bytes& img)
{
    const auto header = readHeader(img.data(), img.size());
    EXPECT_TRUE(header.has_value());
    return header.value_or(Header{});
}

uint8_t pixelAt(const Bytes& img, uint64_t index)
{
    return static_cast<uint8_t>(img.at(HEADER_SIZE + index));
}

bool isEmptyImage(const Bytes& img)
{
    const auto header = readHeader(img.data(), img.size());
    return header.has_value() and header->width == 0 and header->height == 0;
}

/// A gray8 image whose pixel (col, row) is col + 10 * row.
Bytes gradient(uint32_t width, uint32_t height)
{
    std::vector<uint8_t> raw;
    for (uint32_t row = 0; row < height; ++row)
    {
        for (uint32_t col = 0; col < width; ++col)
        {
            raw.push_back(static_cast<uint8_t>(col + (10 * row)));
        }
    }
    return fromRawImage(raw.data(), raw.size(), width, height, Format::GRAY8);
}

Bytes readGzip(const std::filesystem::path& path)
{
    Bytes out;
    gzFile file = gzopen(path.c_str(), "rb");
    if (file == nullptr)
    {
        ADD_FAILURE() << "cannot open " << path;
        return out;
    }
    std::array<int8_t, 1U << 16U> buffer{};
    int read = 0;
    while ((read = gzread(file, buffer.data(), buffer.size())) > 0)
    {
        const auto chunk = std::span(buffer).first(static_cast<size_t>(read));
        out.insert(out.end(), chunk.begin(), chunk.end());
    }
    gzclose(file);
    return out;
}

/// The parameters of one object's chain in the Pong demo's query Q1a, and the expected values of a golden frame.
struct BlobParams
{
    Rect crop;
    Bounds bounds;
    int64_t kernel;
    int64_t minArea;
    int64_t maxArea;
};

struct GoldenFrame
{
    std::string name;
    bool ballFound;
    double ballX, ballY, p1X, p1Y, p2X, p2Y;
    int64_t score1, score2;
};

struct Golden
{
    int64_t width = 0;
    int64_t height = 0;
    int64_t quality = 0;
    std::map<std::string, BlobParams> blobs;
    std::map<int64_t, Rect> scoreRects;
    double scoreThreshold = 0;
    std::vector<GoldenFrame> frames;
    int64_t bandHeight = 0;
    int64_t digitBands = 0;
};

Golden loadGolden(const std::filesystem::path& dir)
{
    Golden golden;
    std::ifstream file(dir / "golden.meta");
    EXPECT_TRUE(file.good()) << "missing " << dir / "golden.meta" << " (run `pong.py golden --out demo/pong/testdata`)";
    std::string line;
    while (std::getline(file, line))
    {
        if (line.empty() or line.starts_with('#'))
        {
            continue;
        }
        std::istringstream fields(line);
        std::string kind;
        fields >> kind;
        if (kind == "size")
        {
            fields >> golden.width >> golden.height;
        }
        else if (kind == "quality")
        {
            fields >> golden.quality;
        }
        else if (kind == "blob")
        {
            std::string name;
            BlobParams params{};
            fields >> name >> params.crop.x0 >> params.crop.y0 >> params.crop.x1 >> params.crop.y1 >> params.bounds.low[0]
                >> params.bounds.low[1] >> params.bounds.low[2] >> params.bounds.high[0] >> params.bounds.high[1] >> params.bounds.high[2]
                >> params.kernel >> params.minArea >> params.maxArea;
            golden.blobs[name] = params;
        }
        else if (kind == "score_rect")
        {
            int64_t player = 0;
            Rect rect{};
            fields >> player >> rect.x0 >> rect.y0 >> rect.x1 >> rect.y1;
            golden.scoreRects[player] = rect;
        }
        else if (kind == "score_threshold")
        {
            fields >> golden.scoreThreshold;
        }
        else if (kind == "frame")
        {
            GoldenFrame frame{};
            int found = 0;
            fields >> frame.name >> found >> frame.ballX >> frame.ballY >> frame.p1X >> frame.p1Y >> frame.p2X >> frame.p2Y >> frame.score1
                >> frame.score2;
            frame.ballFound = found != 0;
            golden.frames.push_back(frame);
        }
        else if (kind == "digits")
        {
            fields >> golden.bandHeight >> golden.digitBands;
        }
        EXPECT_FALSE(fields.fail()) << "cannot parse golden.meta line: " << line;
    }
    return golden;
}

/// IMAGE_LARGEST_BLOB(IMAGE_MORPH_OPEN(IMAGE_IN_RANGE(IMAGE_BGR2HSV(IMAGE_CROP(img, ...)), ...), k), min, max)
Blob detect(const Bytes& frame, const BlobParams& params)
{
    const auto mask = openImage(maskImage(hsvImage(cropImage(frame, params.crop)), params.bounds), params.kernel);
    return unpackBlob(largestBlob(mask.data(), mask.size(), params.minArea, params.maxArea));
}

std::filesystem::path goldenDir()
{
    return PONG_GOLDEN_DIR;
}

void checkFrames(const std::string& suffix, double tolerance)
{
    const auto golden = loadGolden(goldenDir());
    ASSERT_FALSE(golden.frames.empty());
    for (const auto& expected : golden.frames)
    {
        SCOPED_TRACE(expected.name + suffix);
        const auto raw = readGzip(goldenDir() / (expected.name + suffix));
        ASSERT_EQ(raw.size(), golden.width * golden.height * 3);
        const auto frame = fromRawImage(raw.data(), raw.size(), golden.width, golden.height, Format::BGR24);

        /// Centroids are pixel indices; + 0.5 gives the script's coordinates.
        const auto ball = detect(frame, golden.blobs.at("ball"));
        EXPECT_EQ(ball.found, expected.ballFound);
        if (expected.ballFound)
        {
            EXPECT_NEAR(ball.cx + 0.5, expected.ballX, tolerance);
            EXPECT_NEAR(ball.cy + 0.5, expected.ballY, tolerance);
        }
        const auto paddle1 = detect(frame, golden.blobs.at("p1"));
        ASSERT_TRUE(paddle1.found);
        EXPECT_NEAR(paddle1.cx + 0.5, expected.p1X, tolerance);
        EXPECT_NEAR(paddle1.cy + 0.5, expected.p1Y, tolerance);
        const auto paddle2 = detect(frame, golden.blobs.at("p2"));
        ASSERT_TRUE(paddle2.found);
        EXPECT_NEAR(paddle2.cx + 0.5, expected.p2X, tolerance);
        EXPECT_NEAR(paddle2.cy + 0.5, expected.p2Y, tolerance);

        EXPECT_EQ(readSevenSegment(frame.data(), frame.size(), golden.scoreRects.at(1), 2, golden.scoreThreshold), expected.score1);
        EXPECT_EQ(readSevenSegment(frame.data(), frame.size(), golden.scoreRects.at(2), 2, golden.scoreThreshold), expected.score2);
    }
}

void checkDigits(const std::string& file)
{
    const auto golden = loadGolden(goldenDir());
    const auto strip = readGzip(goldenDir() / file);
    const auto bandBytes = static_cast<uint64_t>(golden.width * golden.bandHeight * 3);
    ASSERT_EQ(strip.size(), bandBytes * golden.digitBands);
    for (int64_t index = 0; index < golden.digitBands; ++index)
    {
        SCOPED_TRACE(file + " band " + std::to_string(index));
        const auto band = fromRawImage(
            std::span(strip).subspan(static_cast<uint64_t>(index) * bandBytes, bandBytes).data(),
            bandBytes,
            golden.width,
            golden.bandHeight,
            Format::BGR24);
        EXPECT_EQ(readSevenSegment(band.data(), band.size(), golden.scoreRects.at(1), 2, golden.scoreThreshold), index);
        EXPECT_EQ(readSevenSegment(band.data(), band.size(), golden.scoreRects.at(2), 2, golden.scoreThreshold), 99 - index);
    }
}

/// The operations are free of NES types and need no NES runtime, so the tests use a plain fixture.
class ImageOpsTest : public ::testing::Test
{
};

class ImageOpsGoldenTest : public ImageOpsTest
{
};
}

TEST_F(ImageOpsTest, FromRawWritesTheHeader)
{
    const auto img = gradient(10, 8);
    ASSERT_EQ(img.size(), HEADER_SIZE + 80);
    const auto header = headerOf(img);
    EXPECT_EQ(header.width, 10U);
    EXPECT_EQ(header.height, 8U);
    EXPECT_EQ(header.originX, 0);
    EXPECT_EQ(header.originY, 0);
    EXPECT_EQ(header.format, Format::GRAY8);
    EXPECT_EQ(pixelAt(img, 23), 23); /// (3, 2)
}

TEST_F(ImageOpsTest, FromRawWithAMismatchedSizeOrFormatIsEmpty)
{
    const std::vector<uint8_t> raw(30);
    EXPECT_FALSE(isEmptyImage(fromRawImage(raw.data(), raw.size(), 10, 1, Format::BGR24))) << "10 x 1 x 3 bytes match";
    EXPECT_TRUE(isEmptyImage(fromRawImage(raw.data(), raw.size(), 10, 2, Format::BGR24)));
    EXPECT_TRUE(isEmptyImage(fromRawImage(raw.data(), raw.size(), 4, 4, Format::GRAY8)));
    Bytes out(fromRawSize(raw.size(), 10, 1, 7));
    out.resize(fromRaw(reinterpret_cast<const int8_t*>(raw.data()), raw.size(), 10, 1, 7, out.data())); /// NOLINT
    EXPECT_TRUE(isEmptyImage(out));
    Bytes negative(fromRawSize(raw.size(), -10, -1, 1));
    negative.resize(fromRaw(reinterpret_cast<const int8_t*>(raw.data()), raw.size(), -10, -1, 1, negative.data())); /// NOLINT
    EXPECT_TRUE(isEmptyImage(negative));
}

TEST_F(ImageOpsTest, ReadHeaderRejectsWhatIsNoImage)
{
    auto img = gradient(4, 4);
    EXPECT_TRUE(readHeader(img.data(), img.size()).has_value());
    EXPECT_FALSE(readHeader(nullptr, 0).has_value());
    EXPECT_FALSE(readHeader(img.data(), img.size() - 1).has_value());
    EXPECT_FALSE(readHeader(img.data(), HEADER_SIZE - 1).has_value());
    auto badFormat = img;
    badFormat[20] = 9;
    EXPECT_FALSE(readHeader(badFormat.data(), badFormat.size()).has_value());
    auto badMagic = img;
    badMagic[0] = 'X';
    EXPECT_FALSE(readHeader(badMagic.data(), badMagic.size()).has_value());

    /// Every operation accepts what is no image and returns an empty image, no blob or no reading.
    EXPECT_TRUE(isEmptyImage(cropImage(badMagic, Rect{0, 0, 2, 2})));
    EXPECT_TRUE(isEmptyImage(hsvImage(badMagic)));
    EXPECT_TRUE(isEmptyImage(maskImage(badMagic, Bounds{{0, 0, 0}, {255, 255, 255}})));
    EXPECT_TRUE(isEmptyImage(openImage(badMagic, 3)));
    EXPECT_EQ(largestBlob(badMagic.data(), badMagic.size(), 0, 100), 0U);
    EXPECT_EQ(readSevenSegment(badMagic.data(), badMagic.size(), Rect{0, 0, 4, 4}, 1, 10), -1);
}

TEST_F(ImageOpsTest, CropKeepsOriginalImageCoordinates)
{
    const auto img = gradient(10, 8);
    const auto cropped = cropImage(img, Rect{.x0 = 2, .y0 = 3, .x1 = 6, .y1 = 7});
    auto header = headerOf(cropped);
    EXPECT_EQ(header.width, 4U);
    EXPECT_EQ(header.height, 4U);
    EXPECT_EQ(header.originX, 2);
    EXPECT_EQ(header.originY, 3);
    EXPECT_EQ(pixelAt(cropped, 0), 32);
    EXPECT_EQ(pixelAt(cropped, 5), 43);

    /// A crop of a crop takes original-image coordinates and clamps to what the crop still holds.
    const auto twice = cropImage(cropped, Rect{.x0 = 3, .y0 = 4, .x1 = 100, .y1 = 100});
    header = headerOf(twice);
    EXPECT_EQ(header.width, 3U);
    EXPECT_EQ(header.height, 3U);
    EXPECT_EQ(header.originX, 3);
    EXPECT_EQ(header.originY, 4);
    EXPECT_EQ(pixelAt(twice, 0), 43);

    const auto clamped = cropImage(img, Rect{.x0 = -5, .y0 = -5, .x1 = 2, .y1 = 1});
    header = headerOf(clamped);
    EXPECT_EQ(header.width, 2U);
    EXPECT_EQ(header.height, 1U);
    EXPECT_EQ(header.originX, 0);
    EXPECT_EQ(header.originY, 0);

    EXPECT_TRUE(isEmptyImage(cropImage(img, Rect{20, 0, 30, 5})));
    EXPECT_TRUE(isEmptyImage(cropImage(img, Rect{5, 5, 5, 6})));
}

TEST_F(ImageOpsTest, BgrToHsvUsesOpenCvRanges)
{
    const std::vector<uint8_t> raw{255, 0, 0, /**/ 0, 255, 255, /**/ 0, 0, 0, /**/ 128, 128, 128};
    const auto bgr = cropImage(fromRawImage(raw.data(), raw.size(), 4, 1, Format::BGR24), Rect{.x0 = 1, .y0 = 0, .x1 = 4, .y1 = 1});
    const auto hsv = hsvImage(bgr);
    const auto header = headerOf(hsv);
    EXPECT_EQ(header.format, Format::HSV24);
    EXPECT_EQ(header.originX, 1);
    EXPECT_EQ(pixelAt(hsv, 0), 30); /// yellow
    EXPECT_EQ(pixelAt(hsv, 1), 255);
    EXPECT_EQ(pixelAt(hsv, 2), 255);
    EXPECT_EQ(pixelAt(hsv, 5), 0); /// black: value 0
    EXPECT_EQ(pixelAt(hsv, 7), 0); /// gray: saturation 0
    EXPECT_EQ(pixelAt(hsv, 8), 128);
    EXPECT_EQ(pixelAt(hsvImage(fromRawImage(raw.data(), 3, 1, 1, Format::BGR24)), 0), 120); /// blue

    EXPECT_TRUE(isEmptyImage(hsvImage(gradient(3, 3)))) << "only bgr24 converts";
}

TEST_F(ImageOpsTest, InRangeGivesAGray8Mask)
{
    const std::vector<uint8_t> raw{30, 255, 255, /**/ 30, 50, 255, /**/ 90, 255, 255};
    const auto mask
        = maskImage(fromRawImage(raw.data(), raw.size(), 3, 1, Format::HSV24), Bounds{.low = {20, 100, 100}, .high = {40, 255, 255}});
    EXPECT_EQ(headerOf(mask).format, Format::GRAY8);
    EXPECT_EQ(mask.size(), HEADER_SIZE + 3);
    EXPECT_EQ(pixelAt(mask, 0), 255);
    EXPECT_EQ(pixelAt(mask, 1), 0);
    EXPECT_EQ(pixelAt(mask, 2), 0);

    const auto grayMask = maskImage(gradient(10, 1), Bounds{.low = {3, 0, 0}, .high = {5, 0, 0}});
    EXPECT_EQ(pixelAt(grayMask, 2), 0);
    EXPECT_EQ(pixelAt(grayMask, 3), 255);
    EXPECT_EQ(pixelAt(grayMask, 5), 255);
    EXPECT_EQ(pixelAt(grayMask, 6), 0);
}

TEST_F(ImageOpsTest, MorphOpenRemovesSpecklesAndKeepsShapes)
{
    cv::Mat mask = cv::Mat::zeros(20, 20, CV_8UC1);
    mask(cv::Rect(4, 4, 6, 6)).setTo(255);
    mask.at<uint8_t>(15, 15) = 255;
    const auto opened = openImage(fromMat(mask, Format::GRAY8), 3);
    EXPECT_EQ(pixelAt(opened, (15 * 20) + 15), 0);
    EXPECT_EQ(pixelAt(opened, (4 * 20) + 4), 255);
    EXPECT_EQ(pixelAt(opened, (9 * 20) + 9), 255);
    const auto copied = openImage(fromMat(mask, Format::GRAY8), 1);
    EXPECT_EQ(pixelAt(copied, (15 * 20) + 15), 255);
}

TEST_F(ImageOpsTest, LargestBlobPicksTheLargestComponentWithinTheAreaBounds)
{
    const cv::Mat mask = cv::Mat::zeros(30, 40, CV_8UC1);
    mask(cv::Rect(10, 5, 5, 5)).setTo(255); /// area 25, centroid (12, 7)
    mask(cv::Rect(30, 20, 3, 3)).setTo(255); /// area 9, centroid (31, 21)
    const auto img = cropImage(fromMat(mask, Format::GRAY8), Rect{.x0 = 2, .y0 = 1, .x1 = 40, .y1 = 30});

    auto blob = unpackBlob(largestBlob(img.data(), img.size(), 1, 1000));
    EXPECT_TRUE(blob.found);
    EXPECT_DOUBLE_EQ(blob.cx, 12);
    EXPECT_DOUBLE_EQ(blob.cy, 7);
    EXPECT_EQ(blob.area, 25U);

    blob = unpackBlob(largestBlob(img.data(), img.size(), 1, 20));
    EXPECT_TRUE(blob.found);
    EXPECT_DOUBLE_EQ(blob.cx, 31);
    EXPECT_DOUBLE_EQ(blob.cy, 21);

    EXPECT_FALSE(unpackBlob(largestBlob(img.data(), img.size(), 30, 1000)).found);
    EXPECT_EQ(largestBlob(img.data(), img.size(), 30, 1000), 0U);

    /// Only masks have blobs.
    EXPECT_EQ(largestBlob(hsvImage(fromMat(cv::Mat::zeros(4, 4, CV_8UC3), Format::BGR24)).data(), HEADER_SIZE + 48, 0, 100), 0U);
}

TEST_F(ImageOpsTest, PackedBlobsRoundTripInQuarterPixels)
{
    const auto blob = unpackBlob(packBlob(Blob{.found = true, .cx = 123.25, .cy = 456.6, .area = 99}));
    EXPECT_TRUE(blob.found);
    EXPECT_DOUBLE_EQ(blob.cx, 123.25);
    EXPECT_DOUBLE_EQ(blob.cy, 456.5);
    EXPECT_EQ(blob.area, 99U);
    EXPECT_EQ(unpackBlob(packBlob(Blob{.found = true, .cx = -3, .cy = 1e9, .area = uint64_t{1} << 40U})).area, 0xFFFFFFU);
    EXPECT_EQ(unpackBlob(packBlob(Blob{.found = true, .cx = 1e9, .cy = 0, .area = 1})).cx, 0xFFFF / 4.0);
    EXPECT_EQ(packBlob(Blob{}), 0U);
}

TEST_F(ImageOpsTest, ReadSevenSegmentRejectsBadArguments)
{
    const auto img = fromMat(cv::Mat::zeros(28, 40, CV_8UC3), Format::BGR24);
    EXPECT_EQ(readSevenSegment(img.data(), img.size(), Rect{0, 0, 40, 28}, 0, 50), -1);
    EXPECT_EQ(readSevenSegment(img.data(), img.size(), Rect{0, 0, 41, 28}, 2, 50), -1) << "outside the image";
    EXPECT_EQ(readSevenSegment(img.data(), img.size(), Rect{0, 0, 40, 28}, 2, 50), -1) << "nothing lit is no digit";
}

/// A scene that has nothing to do with Pong: a green disc and a smaller green square on a noisy background with green
/// speckles. The chain finds the disc's center.
TEST_F(ImageOpsTest, SyntheticSceneFindsTheDisc)
{
    cv::Mat scene(240, 320, CV_8UC3);
    /// NOLINTNEXTLINE(bugprone-random-generator-seed) a fixed scene: the test must be deterministic
    std::mt19937 random(7);
    cv::randu(scene, cv::Scalar(0, 0, 0), cv::Scalar(60, 60, 60));
    cv::circle(scene, cv::Point(200, 120), 15, cv::Scalar(30, 200, 40), cv::FILLED, cv::LINE_8);
    cv::rectangle(scene, cv::Rect(40, 40, 8, 8), cv::Scalar(30, 200, 40), cv::FILLED);
    std::uniform_int_distribution<int> column(0, 319);
    std::uniform_int_distribution<int> row(0, 239);
    for (int i = 0; i < 300; ++i)
    {
        scene.at<cv::Vec3b>(row(random), column(random)) = cv::Vec3b(30, 200, 40);
    }
    const auto frame = fromMat(scene, Format::BGR24);
    const auto blob = detect(
        frame,
        BlobParams{
            .crop = Rect{.x0 = 0, .y0 = 0, .x1 = 320, .y1 = 240},
            .bounds = Bounds{.low = {50, 100, 100}, .high = {70, 255, 255}},
            .kernel = 3,
            .minArea = 100,
            .maxArea = 2000});
    ASSERT_TRUE(blob.found);
    EXPECT_NEAR(blob.cx, 200, 0.5);
    EXPECT_NEAR(blob.cy, 120, 0.5);
    EXPECT_GT(blob.area, 600U);
}

TEST_F(ImageOpsGoldenTest, RawFramesWithinOnePixel)
{
    checkFrames(".bgr.gz", 1.0);
}

TEST_F(ImageOpsGoldenTest, MjpegFramesWithinTwoPixels)
{
    checkFrames(".mjpeg" + std::to_string(loadGolden(goldenDir()).quality) + ".bgr.gz", 2.0);
}

/// Not a check: the cost of Q1a's per-frame work (IMAGE_FROM_RAW, three blob chains and two 7-segment reads) on 640x480
/// frames, printed and recorded as a test property.
TEST_F(ImageOpsGoldenTest, ChainCostPerFrame)
{
    const auto golden = loadGolden(goldenDir());
    std::vector<Bytes> raws;
    raws.reserve(golden.frames.size());
    for (const auto& expected : golden.frames)
    {
        raws.push_back(readGzip(goldenDir() / (expected.name + ".bgr.gz")));
    }
    constexpr int rounds = 50;
    uint64_t checksum = 0;
    const auto start = std::chrono::steady_clock::now();
    for (int round = 0; round < rounds; ++round)
    {
        for (const auto& raw : raws)
        {
            const auto frame = fromRawImage(raw.data(), raw.size(), golden.width, golden.height, Format::BGR24);
            for (const auto& [name, params] : golden.blobs)
            {
                checksum += packBlob(detect(frame, params));
            }
            checksum += readSevenSegment(frame.data(), frame.size(), golden.scoreRects.at(1), 2, golden.scoreThreshold);
            checksum += readSevenSegment(frame.data(), frame.size(), golden.scoreRects.at(2), 2, golden.scoreThreshold);
        }
    }
    const auto elapsed = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    const auto perFrame = elapsed / static_cast<double>(rounds * raws.size());
    std::cout << "Q1a chain: " << perFrame << " ms per 640x480 frame (single thread, checksum " << checksum << ")\n";
    RecordProperty("ms_per_frame", std::to_string(perFrame));
    EXPECT_GT(checksum, 0U);
}

TEST_F(ImageOpsGoldenTest, DigitsReadRaw)
{
    checkDigits("digits.bgr.gz");
}

TEST_F(ImageOpsGoldenTest, DigitsReadAfterMjpeg)
{
    checkDigits("digits.mjpeg" + std::to_string(loadGolden(goldenDir()).quality) + ".bgr.gz");
}

/// NOLINTEND(readability-magic-numbers, cppcoreguidelines-pro-bounds-avoid-unchecked-container-access)
}
