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

#include <Image/ImageOps.hpp>

#include <algorithm>
#include <array>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <optional>
#include <utility>
#include <opencv2/core.hpp>
#include <opencv2/core/hal/interface.h>
#include <opencv2/core/mat.hpp>
#include <opencv2/imgproc.hpp>

namespace NES::Image
{
namespace
{
constexpr std::array<char, 4> MAGIC{'N', 'I', 'M', 'G'};
constexpr uint64_t MAX_BLOB_COORDINATE = 0xFFFF;
constexpr uint64_t MAX_BLOB_AREA = 0xFFFFFF;
constexpr int64_t MAX_DIMENSION = int64_t{1U << 15U};
constexpr int64_t MAX_DIGITS = 18;
constexpr int64_t DECIMAL_BASE = 10;

/// The byte offsets of the header fields (see ImageOps.hpp): the magic, then width, height, origin x and y, the format
/// and three reserved bytes.
constexpr uint64_t WIDTH_OFFSET = 4;
constexpr uint64_t HEIGHT_OFFSET = 8;
constexpr uint64_t ORIGIN_X_OFFSET = 12;
constexpr uint64_t ORIGIN_Y_OFFSET = 16;
constexpr uint64_t FORMAT_OFFSET = 20;
constexpr uint64_t RESERVED_OFFSET = 21;

/// A packed blob: bit 0 found, then x and y in quarter pixels (16 bits each), then the area (24 bits).
constexpr uint64_t BLOB_X_SHIFT = 1;
constexpr uint64_t BLOB_Y_SHIFT = 17;
constexpr uint64_t BLOB_AREA_SHIFT = 33;
constexpr double BLOB_SUBPIXELS = 4;

template <typename T>
T readField(const int8_t* data, uint64_t offset)
{
    T value{};
    std::memcpy(&value, data + offset, sizeof(T)); /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
    return value;
}

template <typename T>
void writeField(int8_t* data, uint64_t offset, T value)
{
    std::memcpy(data + offset, &value, sizeof(T)); /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

int8_t* pixels(int8_t* image)
{
    return image + HEADER_SIZE; /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

const int8_t* pixels(const int8_t* image)
{
    return image + HEADER_SIZE; /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

int cvType(Format format)
{
    return format == Format::GRAY8 ? CV_8UC1 : CV_8UC3;
}

/// OpenCV only reads from a Mat that wraps an input, but its constructor takes a non-const pointer.
cv::Mat wrapInput(const int8_t* image, const Header& header)
{
    return {
        static_cast<int>(header.height),
        static_cast<int>(header.width),
        cvType(header.format),
        const_cast<int8_t*>(pixels(image))}; /// NOLINT(cppcoreguidelines-pro-type-const-cast)
}

cv::Mat wrapOutput(int8_t* image, const Header& header)
{
    return {static_cast<int>(header.height), static_cast<int>(header.width), cvType(header.format), pixels(image)};
}

uint64_t writeEmpty(int8_t* out)
{
    writeHeader(out, Header{});
    return HEADER_SIZE;
}

bool empty(const Header& header)
{
    return header.width == 0 or header.height == 0;
}

/// The crop rectangle in the image's own pixel coordinates, clamped to the image.
struct LocalRect
{
    int64_t x0;
    int64_t y0;
    int64_t x1;
    int64_t y1;

    [[nodiscard]] bool empty() const { return x1 <= x0 or y1 <= y0; }
};

LocalRect clampToImage(const Header& header, const Rect& rect)
{
    const auto clampX = [&](int64_t col) { return std::clamp<int64_t>(col - header.originX, 0, header.width); };
    const auto clampY = [&](int64_t row) { return std::clamp<int64_t>(row - header.originY, 0, header.height); };
    return LocalRect{.x0 = clampX(rect.x0), .y0 = clampY(rect.y0), .x1 = clampX(rect.x1), .y1 = clampY(rect.y1)};
}

/// The luminance of a pixel as the 7-segment reader samples it: BT.601 luma for bgr24, the value for hsv24.
double luminance(const int8_t* image, const Header& header, int64_t col, int64_t row)
{
    const auto channelCount = channels(header.format);
    const auto offset = ((static_cast<uint64_t>(row) * header.width) + static_cast<uint64_t>(col)) * channelCount;
    const auto* const pixel = reinterpret_cast<const uint8_t*>(pixels(image)) + offset; /// NOLINT
    switch (header.format)
    {
        case Format::BGR24:
            return (pixel[0] * 0.114) + (pixel[1] * 0.587) + (pixel[2] * 0.299); /// NOLINT
        case Format::HSV24:
            return pixel[2]; /// NOLINT
        case Format::GRAY8:
            return pixel[0]; /// NOLINT
    }
    return 0;
}

/// The digit that a set of lit segments shows (bit 0 = a ... bit 6 = g), or -1.
int64_t digitOf(uint8_t segments)
{
    static constexpr std::array<uint8_t, 10> DIGITS{
        0b0111111, /// 0: abcdef
        0b0000110, /// 1: bc
        0b1011011, /// 2: abdeg
        0b1001111, /// 3: abcdg
        0b1100110, /// 4: bcfg
        0b1101101, /// 5: acdfg
        0b1111101, /// 6: acdefg
        0b0000111, /// 7: abc
        0b1111111, /// 8: abcdefg
        0b1101111, /// 9: abcdfg
    };
    const auto* const found = std::ranges::find(DIGITS, segments);
    return found == DIGITS.end() ? -1 : found - DIGITS.begin();
}
}

uint32_t channels(Format format)
{
    return format == Format::GRAY8 ? 1 : 3;
}

uint64_t imageBytes(const Header& header)
{
    return static_cast<uint64_t>(header.width) * header.height * channels(header.format);
}

std::optional<Header> readHeader(const int8_t* data, uint64_t size)
{
    if (data == nullptr or size < HEADER_SIZE or std::memcmp(data, MAGIC.data(), MAGIC.size()) != 0)
    {
        return std::nullopt;
    }
    const auto format = readField<uint8_t>(data, FORMAT_OFFSET);
    if (format < static_cast<uint8_t>(Format::BGR24) or format > static_cast<uint8_t>(Format::GRAY8))
    {
        return std::nullopt;
    }
    const Header header{
        .width = readField<uint32_t>(data, WIDTH_OFFSET),
        .height = readField<uint32_t>(data, HEIGHT_OFFSET),
        .originX = readField<int32_t>(data, ORIGIN_X_OFFSET),
        .originY = readField<int32_t>(data, ORIGIN_Y_OFFSET),
        .format = static_cast<Format>(format)};
    if (header.width > MAX_DIMENSION or header.height > MAX_DIMENSION or HEADER_SIZE + imageBytes(header) != size)
    {
        return std::nullopt;
    }
    return header;
}

void writeHeader(int8_t* out, const Header& header)
{
    std::memcpy(out, MAGIC.data(), MAGIC.size());
    writeField<uint32_t>(out, WIDTH_OFFSET, header.width);
    writeField<uint32_t>(out, HEIGHT_OFFSET, header.height);
    writeField<int32_t>(out, ORIGIN_X_OFFSET, header.originX);
    writeField<int32_t>(out, ORIGIN_Y_OFFSET, header.originY);
    writeField<uint8_t>(out, FORMAT_OFFSET, static_cast<uint8_t>(header.format));
    writeField<uint8_t>(out, RESERVED_OFFSET, 0);
    writeField<uint16_t>(out, RESERVED_OFFSET + 1, 0);
}

namespace
{
std::optional<Header> rawHeader(uint64_t rawSize, int64_t width, int64_t height, int64_t format)
{
    if (format < static_cast<int64_t>(Format::BGR24) or format > static_cast<int64_t>(Format::GRAY8) or width < 0 or height < 0
        or width > MAX_DIMENSION or height > MAX_DIMENSION)
    {
        return std::nullopt;
    }
    const Header header{
        .width = static_cast<uint32_t>(width),
        .height = static_cast<uint32_t>(height),
        .originX = 0,
        .originY = 0,
        .format = static_cast<Format>(format)};
    if (imageBytes(header) != rawSize)
    {
        return std::nullopt;
    }
    return header;
}
}

uint64_t fromRawSize(uint64_t rawSize, int64_t width, int64_t height, int64_t format)
{
    const auto header = rawHeader(rawSize, width, height, format);
    return header ? HEADER_SIZE + imageBytes(*header) : HEADER_SIZE;
}

uint64_t fromRaw(const int8_t* raw, uint64_t rawSize, int64_t width, int64_t height, int64_t format, int8_t* out)
{
    const auto header = rawHeader(rawSize, width, height, format);
    if (not header or raw == nullptr)
    {
        return writeEmpty(out);
    }
    writeHeader(out, *header);
    std::memcpy(pixels(out), raw, rawSize);
    return HEADER_SIZE + rawSize;
}

uint64_t cropSize(const int8_t* img, uint64_t size, const Rect& rect)
{
    const auto header = readHeader(img, size);
    if (not header)
    {
        return HEADER_SIZE;
    }
    const auto local = clampToImage(*header, rect);
    if (local.empty())
    {
        return HEADER_SIZE;
    }
    return HEADER_SIZE + (static_cast<uint64_t>((local.x1 - local.x0) * (local.y1 - local.y0)) * channels(header->format));
}

uint64_t crop(const int8_t* img, uint64_t size, const Rect& rect, int8_t* out)
{
    const auto header = readHeader(img, size);
    if (not header)
    {
        return writeEmpty(out);
    }
    const auto local = clampToImage(*header, rect);
    if (local.empty())
    {
        return writeEmpty(out);
    }
    const Header cropped{
        .width = static_cast<uint32_t>(local.x1 - local.x0),
        .height = static_cast<uint32_t>(local.y1 - local.y0),
        .originX = static_cast<int32_t>(header->originX + local.x0),
        .originY = static_cast<int32_t>(header->originY + local.y0),
        .format = header->format};
    writeHeader(out, cropped);
    const auto channelCount = channels(header->format);
    const auto rowBytes = static_cast<uint64_t>(cropped.width) * channelCount;
    for (uint64_t row = 0; row < cropped.height; ++row)
    {
        const auto source = (((static_cast<uint64_t>(local.y0) + row) * header->width) + static_cast<uint64_t>(local.x0)) * channelCount;
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-bounds-pointer-arithmetic)
        std::memcpy(pixels(out) + (row * rowBytes), pixels(img) + source, rowBytes);
    }
    return HEADER_SIZE + imageBytes(cropped);
}

uint64_t sameSize(const int8_t* img, uint64_t size)
{
    return readHeader(img, size) ? size : HEADER_SIZE;
}

uint64_t bgrToHsv(const int8_t* img, uint64_t size, int8_t* out)
{
    const auto header = readHeader(img, size);
    if (not header or header->format != Format::BGR24)
    {
        return writeEmpty(out);
    }
    auto hsv = *header;
    hsv.format = Format::HSV24;
    writeHeader(out, hsv);
    if (not empty(hsv))
    {
        auto destination = wrapOutput(out, hsv);
        cv::cvtColor(wrapInput(img, *header), destination, cv::COLOR_BGR2HSV);
    }
    return size;
}

uint64_t inRangeSize(const int8_t* img, uint64_t size)
{
    const auto header = readHeader(img, size);
    return header ? HEADER_SIZE + (static_cast<uint64_t>(header->width) * header->height) : HEADER_SIZE;
}

uint64_t inRange(const int8_t* img, uint64_t size, const Bounds& bounds, int8_t* out)
{
    const auto header = readHeader(img, size);
    if (not header)
    {
        return writeEmpty(out);
    }
    auto mask = *header;
    mask.format = Format::GRAY8;
    writeHeader(out, mask);
    if (not empty(mask))
    {
        const auto toScalar = [](const std::array<int64_t, 3>& values)
        { return cv::Scalar(static_cast<double>(values.at(0)), static_cast<double>(values.at(1)), static_cast<double>(values.at(2))); };
        auto destination = wrapOutput(out, mask);
        cv::inRange(wrapInput(img, *header), toScalar(bounds.low), toScalar(bounds.high), destination);
    }
    return HEADER_SIZE + imageBytes(mask);
}

uint64_t morphOpen(const int8_t* img, uint64_t size, int64_t kernel, int8_t* out)
{
    const auto header = readHeader(img, size);
    if (not header)
    {
        return writeEmpty(out);
    }
    writeHeader(out, *header);
    if (not empty(*header))
    {
        if (kernel <= 1)
        {
            std::memcpy(pixels(out), pixels(img), imageBytes(*header));
        }
        else
        {
            const auto kernelSize = static_cast<int>(std::min<int64_t>(kernel, MAX_DIMENSION));
            auto destination = wrapOutput(out, *header);
            cv::morphologyEx(
                wrapInput(img, *header),
                destination,
                cv::MORPH_OPEN,
                cv::getStructuringElement(cv::MORPH_RECT, cv::Size(kernelSize, kernelSize)));
        }
    }
    return size;
}

uint64_t packBlob(const Blob& blob)
{
    if (not blob.found)
    {
        return 0;
    }
    const auto quarter = [](double value)
    { return static_cast<uint64_t>(std::clamp<double>(std::round(value * BLOB_SUBPIXELS), 0, static_cast<double>(MAX_BLOB_COORDINATE))); };
    return 1U | (quarter(blob.cx) << BLOB_X_SHIFT) | (quarter(blob.cy) << BLOB_Y_SHIFT)
        | (std::min(blob.area, MAX_BLOB_AREA) << BLOB_AREA_SHIFT);
}

Blob unpackBlob(uint64_t packed)
{
    return Blob{
        .found = (packed & 1U) != 0,
        .cx = static_cast<double>((packed >> BLOB_X_SHIFT) & MAX_BLOB_COORDINATE) / BLOB_SUBPIXELS,
        .cy = static_cast<double>((packed >> BLOB_Y_SHIFT) & MAX_BLOB_COORDINATE) / BLOB_SUBPIXELS,
        .area = (packed >> BLOB_AREA_SHIFT) & MAX_BLOB_AREA};
}

uint64_t largestBlob(const int8_t* img, uint64_t size, int64_t minArea, int64_t maxArea)
{
    const auto header = readHeader(img, size);
    if (not header or header->format != Format::GRAY8 or empty(*header))
    {
        return 0;
    }
    cv::Mat labels;
    cv::Mat stats;
    cv::Mat centroids;
    const auto count = cv::connectedComponentsWithStats(wrapInput(img, *header), labels, stats, centroids, 8, CV_32S);
    Blob best;
    for (int label = 1; label < count; ++label)
    {
        const auto area = static_cast<int64_t>(stats.at<int>(label, cv::CC_STAT_AREA));
        if (area < minArea or area > maxArea or (best.found and std::cmp_less_equal(area, best.area)))
        {
            continue;
        }
        best = Blob{
            .found = true,
            .cx = centroids.at<double>(label, 0) + header->originX,
            .cy = centroids.at<double>(label, 1) + header->originY,
            .area = static_cast<uint64_t>(area)};
    }
    return packBlob(best);
}

int64_t readSevenSegment(const int8_t* img, uint64_t size, const Rect& rect, int64_t digits, double threshold)
{
    const auto header = readHeader(img, size);
    if (not header or digits < 1 or digits > MAX_DIGITS or rect.x1 <= rect.x0 or rect.y1 <= rect.y0)
    {
        return -1;
    }
    if (rect.x0 < header->originX or rect.y0 < header->originY or rect.x1 > header->originX + static_cast<int64_t>(header->width)
        or rect.y1 > header->originY + static_cast<int64_t>(header->height))
    {
        return -1;
    }

    /// The same geometry as pong.py's reference reader: thickness = height / 7, digits one thickness apart, every
    /// segment sampled in a small square around its center (a single pixel for thin segments).
    const auto height = static_cast<double>(rect.y1 - rect.y0);
    const auto thickness = height / 7;
    const auto width
        = (static_cast<double>(rect.x1 - rect.x0) - (static_cast<double>(digits - 1) * thickness)) / static_cast<double>(digits);
    const std::array<std::array<double, 2>, 7> centers{{
        {width / 2, thickness / 2}, /// a
        {width - (thickness / 2), (height / 4) + (thickness / 4)}, /// b
        {width - (thickness / 2), (3 * height / 4) - (thickness / 4)}, /// c
        {width / 2, height - (thickness / 2)}, /// d
        {thickness / 2, (3 * height / 4) - (thickness / 4)}, /// e
        {thickness / 2, (height / 4) + (thickness / 4)}, /// f
        {width / 2, height / 2}, /// g
    }};
    const auto radius = std::max<int64_t>(1, static_cast<int64_t>(thickness / 4));

    int64_t value = 0;
    for (int64_t digit = 0; digit < digits; ++digit)
    {
        const auto cellX = static_cast<double>(rect.x0) + (static_cast<double>(digit) * (width + thickness));
        uint8_t lit = 0;
        for (size_t segment = 0; segment < centers.size(); ++segment)
        {
            const auto centerCol = static_cast<int64_t>(cellX + centers.at(segment).at(0)) - header->originX;
            const auto centerRow = static_cast<int64_t>(static_cast<double>(rect.y0) + centers.at(segment).at(1)) - header->originY;
            double sum = 0;
            int64_t samples = 0;
            for (auto row = std::max<int64_t>(0, centerRow - radius + 1); row < std::min<int64_t>(header->height, centerRow + radius);
                 ++row)
            {
                for (auto col = std::max<int64_t>(0, centerCol - radius + 1); col < std::min<int64_t>(header->width, centerCol + radius);
                     ++col)
                {
                    sum += luminance(img, *header, col, row);
                    ++samples;
                }
            }
            if (samples > 0 and sum / static_cast<double>(samples) >= threshold)
            {
                lit = static_cast<uint8_t>(lit | (1U << segment));
            }
        }
        const auto shown = digitOf(lit);
        if (shown < 0)
        {
            return -1;
        }
        value = (value * DECIMAL_BASE) + shown;
    }
    return value;
}

}
