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
#include <map>
#include <memory_resource>
#include <mutex>
#include <optional>
#include <set>
#include <utility>

namespace NES
{

/// A memory resource of shared memory (memfd), which another process can map if it gets the file descriptor, such as the processes of
/// out-of-process UDFs, which read and write the buffers of the worker in place.
///
/// The allocations come from one area, so that a process maps all of them at once: the buffer pool, and the unpooled buffers of large
/// VARSIZED values. The area is address space; its pages take memory once they are used, and stay for the next allocation.
/// An allocation that does not fit into the area gets a mapping of its own.
class SharedMemoryAllocator final : public std::pmr::memory_resource
{
public:
    /// Shared memory: its memfd, and where it is mapped in this process.
    struct Mapping
    {
        int fd;
        std::byte* base;
        size_t size;

        [[nodiscard]] bool contains(const void* address, size_t length) const;
    };

    /// `areaSize` is the size of the area. With 0, each allocation is a mapping of its own.
    explicit SharedMemoryAllocator(size_t areaSize = 0);
    ~SharedMemoryAllocator() override;

    SharedMemoryAllocator(const SharedMemoryAllocator&) = delete;
    SharedMemoryAllocator& operator=(const SharedMemoryAllocator&) = delete;
    SharedMemoryAllocator(SharedMemoryAllocator&&) = delete;
    SharedMemoryAllocator& operator=(SharedMemoryAllocator&&) = delete;

    /// The shared memory, of any SharedMemoryAllocator of the process, that contains `address`.
    [[nodiscard]] static std::optional<Mapping> containing(const void* address);
    /// Whether the process has shared memory of a SharedMemoryAllocator.
    [[nodiscard]] static bool inUse();

private:
    void* do_allocate(size_t bytes, size_t alignment) override;
    void do_deallocate(void* p, size_t bytes, size_t alignment) override;
    bool do_is_equal(const memory_resource& other) const noexcept override { return this == &other; }

    /// The free ranges of the area by offset, and by size, then offset.
    std::mutex mutex;
    std::optional<Mapping> area;
    std::map<size_t, size_t> freeByOffset;
    std::set<std::pair<size_t, size_t>> freeBySize;

    void addFree(size_t offset, size_t size);
    void removeFree(std::map<size_t, size_t>::iterator range);
};

}
