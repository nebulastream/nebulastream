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

#include "PinnedBuffers.hpp"

#include <algorithm>
#include <bit>
#include <cstddef>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <vector>

#include <Runtime/TupleBuffer.hpp>
#include <Runtime/UnpooledChunksManager.hpp>
#include "GpuCommon.hpp"

namespace NES::Gpu
{

namespace
{
constexpr size_t BUFFER_ALIGNMENT = 64;
constexpr size_t DEFAULT_LIMIT = size_t{8} << 30U;
}

/// Pinned host memory (cudaMallocHost) that is kept for reuse, at most `limit` bytes in total. `allocate` returns nullptr above the
/// limit, which UnpooledChunksManager passes on as "no buffer". Buffers are released on any thread; only `allocate` and the
/// destructor call CUDA.
class PinnedMemoryResource final : public std::pmr::memory_resource
{
public:
    explicit PinnedMemoryResource(const size_t limit) : limit(limit) { }

    PinnedMemoryResource(const PinnedMemoryResource&) = delete;
    PinnedMemoryResource& operator=(const PinnedMemoryResource&) = delete;
    PinnedMemoryResource(PinnedMemoryResource&&) = delete;
    PinnedMemoryResource& operator=(PinnedMemoryResource&&) = delete;

    ~PinnedMemoryResource() override { freeUnused(); }

    [[nodiscard]] bool contains(const void* data) const
    {
        const std::scoped_lock lock(mutex);
        const auto next = sizes.upper_bound(data);
        if (next == sizes.begin())
        {
            return false;
        }
        const auto& [block, size] = *std::prev(next);
        return static_cast<const std::byte*>(data) < static_cast<const std::byte*>(block) + size;
    }

private:
    /// Sizes in steps of a quarter of their power of two, so that outputs of similar size use the same blocks.
    static size_t roundUp(const size_t bytes)
    {
        const auto step = std::max<size_t>(std::bit_floor(bytes) / 4, 4096);
        return (bytes + step - 1) / step * step;
    }

    void freeUnused()
    {
        for (const auto& [size, blocks] : unused)
        {
            for (auto* block : blocks)
            {
                CudaRuntime::get().freeHost(block);
                sizes.erase(block);
                pinned -= size;
            }
        }
        unused.clear();
    }

    void* do_allocate(const size_t bytes, size_t) override
    {
        const auto size = roundUp(bytes);
        const std::scoped_lock lock(mutex);
        /// The block that was released last is the most likely to be in the CPU caches.
        for (auto entry = unused.lower_bound(size); entry != unused.end() && entry->first <= 2 * size; ++entry)
        {
            if (!entry->second.empty())
            {
                auto* block = entry->second.back();
                entry->second.pop_back();
                return block;
            }
        }
        if (pinned + size > limit)
        {
            freeUnused();
            if (pinned + size > limit)
            {
                return nullptr;
            }
        }
        void* block = nullptr;
        CudaRuntime::get().check(CudaRuntime::get().mallocHost(&block, size), "cudaMallocHost");
        sizes.emplace(block, size);
        pinned += size;
        return block;
    }

    void do_deallocate(void* block, size_t, size_t) override
    {
        const std::scoped_lock lock(mutex);
        unused[sizes.at(block)].push_back(block);
    }

    [[nodiscard]] bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override { return this == &other; }

    size_t limit;
    mutable std::mutex mutex;
    size_t pinned = 0;
    std::map<const void*, size_t> sizes;
    std::map<size_t, std::vector<void*>> unused;
};

std::shared_ptr<PinnedBuffers> PinnedBuffers::acquire()
{
    static std::mutex mutex;
    static std::weak_ptr<PinnedBuffers> shared;
    const std::scoped_lock lock(mutex);
    auto buffers = shared.lock();
    if (!buffers)
    {
        buffers = std::make_shared<PinnedBuffers>();
        shared = buffers;
    }
    return buffers;
}

PinnedBuffers::PinnedBuffers()
    : limit(environmentNumber("NES_INFERENCE_PINNED_BYTES", DEFAULT_LIMIT))
    , memory(std::make_shared<PinnedMemoryResource>(limit))
    , chunks(memory, std::numeric_limits<size_t>::max())
{
}

bool PinnedBuffers::contains(const void* data) const
{
    return memory->contains(data);
}

std::optional<TupleBuffer> PinnedBuffers::tryGet(const size_t bytes)
{
    if (bytes < MIN_BYTES || bytes > limit)
    {
        return std::nullopt;
    }
    return chunks.getUnpooledBuffer(bytes, BUFFER_ALIGNMENT, nullptr);
}

}
