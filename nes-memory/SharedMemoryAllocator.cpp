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

#include <Runtime/Allocator/SharedMemoryAllocator.hpp>

#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <iterator>
#include <map>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include <unistd.h>
#include <sys/mman.h>

#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
struct Mappings
{
    std::mutex mutex;
    /// In the order of allocation.
    std::vector<SharedMemoryAllocator::Mapping> live;
};

Mappings& mappings()
{
    static Mappings instance;
    return instance;
}
}

bool SharedMemoryAllocator::Mapping::contains(const void* address, const size_t length) const
{
    const auto* const begin = static_cast<const std::byte*>(address);
    return begin >= base && length <= size && begin - base <= static_cast<std::ptrdiff_t>(size - length);
}

std::optional<SharedMemoryAllocator::Mapping> SharedMemoryAllocator::containing(const void* address)
{
    auto& [mutex, live] = mappings();
    const std::scoped_lock lock(mutex);
    const auto mapping = std::ranges::find_if(live, [&](const Mapping& candidate) { return candidate.contains(address, 1); });
    return mapping == live.end() ? std::nullopt : std::optional{*mapping};
}

bool SharedMemoryAllocator::inUse()
{
    auto& [mutex, live] = mappings();
    const std::scoped_lock lock(mutex);
    return !live.empty();
}

namespace
{
size_t roundToPages(const size_t bytes)
{
    static const auto pageSize = static_cast<size_t>(sysconf(_SC_PAGESIZE));
    return (bytes + pageSize - 1) / pageSize * pageSize;
}

SharedMemoryAllocator::Mapping map(const size_t bytes)
{
    const int fd = memfd_create("nes-buffers", MFD_CLOEXEC);
    if (fd < 0)
    {
        throw BufferAllocationFailure("Failed to create shared memory: {}", std::strerror(errno)); /// NOLINT(concurrency-mt-unsafe)
    }
    void* memory = MAP_FAILED;
    if (ftruncate(fd, static_cast<off_t>(bytes)) == 0)
    {
        memory = mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    }
    if (memory == MAP_FAILED)
    {
        const auto error = errno;
        ::close(fd);
        throw BufferAllocationFailure(
            "Failed to map shared memory of {} bytes: {}", bytes, std::strerror(error)); /// NOLINT(concurrency-mt-unsafe)
    }
    /// Asks for 2 MiB pages where the system allows them for shared memory (transparent_hugepage/shmem_enabled set to advise or
    /// always). Every UDF process that maps this memory gets a page fault for each page it touches first; with 2 MiB pages these are
    /// 512 times fewer than with 4 KiB pages (E53, E54). Without that setting the call has no effect, so its result is ignored.
    madvise(memory, bytes, MADV_HUGEPAGE);
    const SharedMemoryAllocator::Mapping mapping{.fd = fd, .base = static_cast<std::byte*>(memory), .size = bytes};
    auto& [mutex, live] = mappings();
    const std::scoped_lock lock(mutex);
    live.push_back(mapping);
    return mapping;
}

void unmap(std::byte* base)
{
    size_t size = 0;
    {
        auto& [mutex, live] = mappings();
        const std::scoped_lock lock(mutex);
        const auto mapping = std::ranges::find(live, base, &SharedMemoryAllocator::Mapping::base);
        INVARIANT(mapping != live.end(), "The shared memory to free does not exist");
        size = mapping->size;
        ::close(mapping->fd);
        live.erase(mapping);
    }
    munmap(base, size);
}
}

SharedMemoryAllocator::SharedMemoryAllocator(const size_t areaSize)
{
    if (areaSize > 0)
    {
        area = map(roundToPages(areaSize));
        addFree(0, area->size);
    }
}

SharedMemoryAllocator::~SharedMemoryAllocator()
{
    if (area)
    {
        unmap(area->base);
    }
}

void SharedMemoryAllocator::addFree(const size_t offset, const size_t size)
{
    freeByOffset.emplace(offset, size);
    freeBySize.emplace(size, offset);
}

void SharedMemoryAllocator::removeFree(const std::map<size_t, size_t>::iterator range)
{
    freeBySize.erase({range->second, range->first});
    freeByOffset.erase(range);
}

void* SharedMemoryAllocator::do_allocate(const size_t bytes, [[maybe_unused]] const size_t alignment)
{
    INVARIANT(alignment <= static_cast<size_t>(sysconf(_SC_PAGESIZE)), "A shared mapping is only page aligned, not to {}", alignment);
    const auto size = roundToPages(bytes);
    if (area)
    {
        const std::scoped_lock lock(mutex);
        /// The smallest range that is large enough, and of those the first, so that the same pages are used again.
        if (const auto best = freeBySize.lower_bound({size, 0}); best != freeBySize.end())
        {
            const auto [rangeSize, offset] = *best;
            removeFree(freeByOffset.find(offset));
            if (rangeSize > size)
            {
                addFree(offset + size, rangeSize - size);
            }
            return area->base + offset;
        }
    }
    return map(size).base;
}

void SharedMemoryAllocator::do_deallocate(void* p, const size_t bytes, size_t)
{
    if (!area || !area->contains(p, 1))
    {
        unmap(static_cast<std::byte*>(p));
        return;
    }
    const std::scoped_lock lock(mutex);
    auto offset = static_cast<size_t>(static_cast<std::byte*>(p) - area->base);
    auto size = roundToPages(bytes);
    /// Joins the range with the free ranges next to it.
    if (const auto next = freeByOffset.find(offset + size); next != freeByOffset.end())
    {
        size += next->second;
        removeFree(next);
    }
    if (const auto after = freeByOffset.lower_bound(offset); after != freeByOffset.begin())
    {
        if (const auto previous = std::prev(after); previous->first + previous->second == offset)
        {
            offset = previous->first;
            size += previous->second;
            removeFree(previous);
        }
    }
    addFree(offset, size);
}

}
