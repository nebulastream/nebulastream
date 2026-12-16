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
#include <unordered_map>
#include <utility>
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

class BinaryStore
{
    std::unordered_map<uint64_t, Blob> blobs;
    uint64_t nextId = 0;

    static Blob copyOf(const std::span<const std::byte> blob)
    {
        /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
        auto bytes = std::make_shared<std::byte[]>(blob.size());
        std::ranges::copy(blob, bytes.get());
        return {.bytes = std::move(bytes), .size = blob.size()};
    }

public:
    BinaryStore() = default;

    uint64_t store(const std::span<const std::byte> blob)
    {
        const auto id = nextId++;
        blobs.emplace(id, copyOf(blob));
        return id;
    }

    /// Stores `blob` without copying it. A blob whose bytes are already stored keeps its id, so their owners share one entry.
    uint64_t store(Blob blob)
    {
        if (blob.bytes)
        {
            if (const auto found = std::ranges::find_if(blobs, [&](const auto& entry) { return entry.second.bytes == blob.bytes; });
                found != blobs.end())
            {
                return found->first;
            }
        }
        const auto id = nextId++;
        blobs.emplace(id, std::move(blob));
        return id;
    }

    void insert(const uint64_t id, const std::span<const std::byte> blob) { blobs.insert_or_assign(id, copyOf(blob)); }

    [[nodiscard]] std::span<const std::byte> read(const uint64_t id) const { return readShared(id).view(); }

    [[nodiscard]] const Blob& readShared(const uint64_t id) const
    {
        const auto it = blobs.find(id);
        if (it == blobs.end())
        {
            throw CannotDeserialize("Binary store has no blob for id {}", id);
        }
        return it->second;
    }

    [[nodiscard]] bool contains(const uint64_t id) const { return blobs.contains(id); }

    [[nodiscard]] size_t size() const { return blobs.size(); }

    [[nodiscard]] const std::unordered_map<uint64_t, Blob>& entries() const { return blobs; }
};

struct BlobWriter
{
    std::shared_ptr<BinaryStore> store;

    [[nodiscard]] uint64_t write(const std::span<const std::byte> blob) const
    {
        if (store == nullptr)
        {
            throw CannotSerialize("BlobWriter used without a store");
        }
        return store->store(blob);
    }

    [[nodiscard]] uint64_t write(Blob blob) const
    {
        if (store == nullptr)
        {
            throw CannotSerialize("BlobWriter used without a store");
        }
        return store->store(std::move(blob));
    }
};

struct BlobReader
{
    std::shared_ptr<const BinaryStore> store;

    [[nodiscard]] std::span<const std::byte> read(const uint64_t id) const
    {
        if (store == nullptr)
        {
            throw CannotDeserialize("BlobReader used without a store");
        }
        return store->read(id);
    }

    [[nodiscard]] Blob readShared(const uint64_t id) const
    {
        if (store == nullptr)
        {
            throw CannotDeserialize("BlobReader used without a store");
        }
        return store->readShared(id);
    }
};
}
