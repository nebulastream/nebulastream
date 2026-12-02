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

#include <array>
#include <cstdint>
#include <optional>

/// The native operations behind the IMAGE_* functions. They work on image values: VARSIZED bytes with a 24-byte header
/// followed by packed pixels, row after row. Until NES has an image data type, the header carries the meaning of the
/// bytes, so that the functions compose in SQL without repeating sizes and formats:
///
///   offset  size  field
///   0       4     magic "NIMG"
///   4       4     width (u32)
///   8       4     height (u32)
///   12      4     origin_x (i32): where pixel (0, 0) sits in the original image
///   16      4     origin_y (i32)
///   20      1     format: 1 = bgr24, 2 = hsv24 (OpenCV ranges, H 0-180), 3 = gray8 (masks: 0 or 255)
///   21      3     reserved (0)
///
/// Cropping keeps the origin, so every coordinate that a function takes or returns is in original-image coordinates.
/// An invalid input (no header, a size that does not match the header, a wrong format) gives an empty image (0 x 0),
/// which every function accepts: a blob is then not found and a 7-segment reading is -1. The functions never throw,
/// because they run inside compiled query code.
///
/// Every function is stateless and safe to call from parallel worker threads.
namespace NES::Image
{

constexpr uint64_t HEADER_SIZE = 24;

enum class Format : uint8_t
{
    BGR24 = 1,
    HSV24 = 2,
    GRAY8 = 3
};

struct Header
{
    uint32_t width = 0;
    uint32_t height = 0;
    int32_t originX = 0;
    int32_t originY = 0;
    Format format = Format::GRAY8;
};

/// A rectangle [x0, x1) x [y0, y1) in original-image coordinates.
struct Rect
{
    int64_t x0;
    int64_t y0;
    int64_t x1;
    int64_t y1;
};

[[nodiscard]] uint32_t channels(Format format);
[[nodiscard]] uint64_t imageBytes(const Header& header);

/// The header of a valid image value; nullopt if the bytes are not one.
[[nodiscard]] std::optional<Header> readHeader(const int8_t* data, uint64_t size);
void writeHeader(int8_t* out, const Header& header);

/// IMAGE_FROM_RAW(bytes, width, height, format): adds the header to raw pixels (one copy).
[[nodiscard]] uint64_t fromRawSize(uint64_t rawSize, int64_t width, int64_t height, int64_t format);
uint64_t fromRaw(const int8_t* raw, uint64_t rawSize, int64_t width, int64_t height, int64_t format, int8_t* out);

/// IMAGE_CROP(img, x0, y0, x1, y1): the rectangle [x0, x1) x [y0, y1) in original-image coordinates, clamped to the image.
[[nodiscard]] uint64_t cropSize(const int8_t* img, uint64_t size, const Rect& rect);
uint64_t crop(const int8_t* img, uint64_t size, const Rect& rect, int8_t* out);

/// IMAGE_BGR2HSV(img): cvtColor(BGR2HSV). The output has the size of the input (sameSize).
uint64_t bgrToHsv(const int8_t* img, uint64_t size, int8_t* out);

/// IMAGE_IN_RANGE(img, lo0, lo1, lo2, hi0, hi1, hi2): inRange, a gray8 mask (255 where every channel is within its
/// bounds, inclusive). A gray8 input uses the bounds of channel 0 only.
struct Bounds
{
    std::array<int64_t, 3> low;
    std::array<int64_t, 3> high;
};

[[nodiscard]] uint64_t inRangeSize(const int8_t* img, uint64_t size);
uint64_t inRange(const int8_t* img, uint64_t size, const Bounds& bounds, int8_t* out);

/// IMAGE_MORPH_OPEN(mask, k): morphologyEx(OPEN) with a k x k rectangle; k <= 1 copies. The output has the size of the input.
[[nodiscard]] uint64_t sameSize(const int8_t* img, uint64_t size);
uint64_t morphOpen(const int8_t* img, uint64_t size, int64_t kernel, int8_t* out);

/// IMAGE_LARGEST_BLOB(mask, min_area, max_area): the largest 8-connected component with an area in [min_area, max_area].
/// Packed result: bit 0 found, bits 1-16 cx * 4, bits 17-32 cy * 4 (original-image coordinates in quarter pixels; the
/// centroid of the pixel indices, as OpenCV computes it), bits 33-56 the area (saturating).
[[nodiscard]] uint64_t largestBlob(const int8_t* img, uint64_t size, int64_t minArea, int64_t maxArea);

struct Blob
{
    bool found = false;
    double cx = 0;
    double cy = 0;
    uint64_t area = 0;
};

[[nodiscard]] uint64_t packBlob(const Blob& blob);
[[nodiscard]] Blob unpackBlob(uint64_t packed);

/// IMAGE_READ_7SEG(img, x0, y0, x1, y1, digits, threshold): reads a number from a 7-segment display in the rectangle
/// (original-image coordinates). The rectangle holds `digits` digits of equal width; the segments are height / 7 thick,
/// and the digits are one segment thickness apart. Each segment is sampled at its center against `threshold` on the
/// luminance (bgr24), the value (hsv24) or the gray level (gray8). -1 if a cell shows no valid digit or the rectangle
/// is outside the image.
[[nodiscard]] int64_t readSevenSegment(const int8_t* img, uint64_t size, const Rect& rect, int64_t digits, double threshold);

}
