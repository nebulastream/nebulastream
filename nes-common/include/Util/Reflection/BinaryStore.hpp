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
#include <span>
#include <vector>
#include <ErrorHandling.hpp>

namespace NES
{

class BlobWriter
{
public:
    virtual ~BlobWriter() = default;
    [[nodiscard]] virtual uint64_t write(std::span<const std::byte> blob) = 0;
};

class BlobReader
{
public:
    virtual ~BlobReader() = default;
    [[nodiscard]] virtual std::span<const std::byte> read(uint64_t id) const = 0;
};

class BinaryStore final : public BlobWriter, public BlobReader
{
    std::vector<std::vector<std::byte>> blobs;

public:
    BinaryStore() = default;

    explicit BinaryStore(const std::span<const std::span<const std::byte>> initialBlobs)
    {
        blobs.reserve(initialBlobs.size());
        for (const auto blob : initialBlobs)
        {
            blobs.emplace_back(blob.begin(), blob.end());
        }
    }

    [[nodiscard]] uint64_t write(const std::span<const std::byte> blob) override
    {
        const uint64_t id = blobs.size();
        blobs.emplace_back(blob.begin(), blob.end());
        return id;
    }

    [[nodiscard]] std::span<const std::byte> read(const uint64_t id) const override
    {
        if (id >= blobs.size())
        {
            throw CannotDeserialize("Binary store has no blob for id {}", id);
        }
        return blobs.at(id);
    }

    [[nodiscard]] bool contains(const uint64_t id) const { return id < blobs.size(); }

    [[nodiscard]] size_t size() const { return blobs.size(); }

    [[nodiscard]] const std::vector<std::vector<std::byte>>& entries() const { return blobs; }
};

}
