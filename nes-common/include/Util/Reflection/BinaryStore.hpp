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

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <utility>
#include <vector>
#include <ErrorHandling.hpp>

namespace NES
{

/// Bytes shared with their owner, so that storing or reading a blob does not copy them.
struct Blob
{
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    std::shared_ptr<const std::byte[]> bytes;
    size_t size = 0;

    [[nodiscard]] std::span<const std::byte> view() const
    {
        if (!bytes)
        {
            return {};
        }
        return {bytes.get(), size};
    }
};

class BlobWriter
{
public:
    virtual ~BlobWriter() = default;
    [[nodiscard]] virtual uint64_t write(std::span<const std::byte> blob) = 0;
    /// Stores `blob` without copying it. A blob whose bytes are already stored keeps its id, so their owners share one entry.
    [[nodiscard]] virtual uint64_t write(Blob blob) = 0;
};

class BlobReader
{
public:
    virtual ~BlobReader() = default;
    [[nodiscard]] virtual std::span<const std::byte> read(uint64_t id) const = 0;
    [[nodiscard]] virtual Blob readShared(uint64_t id) const = 0;
};

class BinaryStore final : public BlobWriter, public BlobReader
{
    std::vector<Blob> blobs;

    static Blob copyOf(const std::span<const std::byte> blob)
    {
        /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
        auto bytes = std::make_shared<std::byte[]>(blob.size());
        std::ranges::copy(blob, bytes.get());
        return {.bytes = std::move(bytes), .size = blob.size()};
    }

public:
    BinaryStore() = default;

    explicit BinaryStore(const std::span<const std::span<const std::byte>> initialBlobs)
    {
        blobs.reserve(initialBlobs.size());
        for (const auto blob : initialBlobs)
        {
            blobs.push_back(copyOf(blob));
        }
    }

    [[nodiscard]] uint64_t write(const std::span<const std::byte> blob) override
    {
        const uint64_t id = blobs.size();
        blobs.push_back(copyOf(blob));
        return id;
    }

    [[nodiscard]] uint64_t write(Blob blob) override
    {
        if (blob.bytes)
        {
            if (const auto found = std::ranges::find(blobs, blob.bytes, &Blob::bytes); found != blobs.end())
            {
                return static_cast<uint64_t>(found - blobs.begin());
            }
        }
        const uint64_t id = blobs.size();
        blobs.push_back(std::move(blob));
        return id;
    }

    [[nodiscard]] std::span<const std::byte> read(const uint64_t id) const override { return readShared(id).view(); }

    [[nodiscard]] Blob readShared(const uint64_t id) const override
    {
        if (id >= blobs.size())
        {
            throw CannotDeserialize("Binary store has no blob for id {}", id);
        }
        return blobs.at(id);
    }

    [[nodiscard]] bool contains(const uint64_t id) const { return id < blobs.size(); }

    [[nodiscard]] size_t size() const { return blobs.size(); }

    [[nodiscard]] const std::vector<Blob>& entries() const { return blobs; }
};

}
