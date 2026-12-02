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

#include <PythonUdfRuntime.hpp>

#include <algorithm>
#include <array>
#include <atomic>
#include <cassert>
#include <cctype>
#include <charconv>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <limits>
#include <locale>
#include <memory>
#include <new>
#include <optional>
#include <mutex>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>
#include <csignal>
#include <strings.h>
#include <sys/mman.h>
#include <unistd.h>
#include <unwind.h>
#include <Util/Sanitizer.hpp>
#include <Util/Strings.hpp>
#include <fmt/format.h>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <PythonUdfAbi.hpp>
#include <third_party/scipy/rectangular_lsap.h>

/// Codon runtime ABI: pointers passed as integers, LEB128 decoding loops, and the C symbol table handed to Codon.
/// NOLINTBEGIN(performance-no-int-to-ptr,cppcoreguidelines-avoid-do-while,modernize-avoid-c-arrays,clang-analyzer-core.NullDereference,cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-pro-bounds-pointer-arithmetic,cppcoreguidelines-avoid-non-const-global-variables,readability-magic-numbers,hicpp-signed-bitwise,readability-identifier-naming)

namespace NES
{
namespace
{
/// Set while a UDF module's globals are initialized: those allocations back module-level state that outlives every
/// invocation, so they bypass the per-invocation scratch region. Bounded by the module's globals; never freed.
thread_local bool persistentPythonUdfAllocation = false;

/// The module-level state of one Codon UDF module on one thread (CodonModuleState.cpp moves the module's globals here).
/// A UDF call is a scalar function: it starts from the state after the module's initialization, and what it writes to
/// module-level state is gone at the next call. Thus a module-level cache is empty in every call, and an object of a call
/// that a call stores in module-level state never outlives the call.
///
/// The reset area holds the reset block (the module's globals) and what the module's initialization allocates. After the
/// initialization, the runtime keeps a copy (pristine) and makes the area read-only. The first write of a call to a page
/// raises SIGSEGV; the handler makes the page writable and records it. Before each call, the runtime copies the recorded
/// pages back from the copy, without a system call; a page stays writable, so a UDF that writes the same pages in every
/// call raises no more faults. When more than MaxWritablePages are recorded, the runtime makes them read-only again.
///
/// The generators of `random` and `numpy.random` keep their state in memory of the runtime (nes_udf_random_state), which
/// the instance owns but does not restore: each call gets new numbers. Each thread has its own instance, so threads never
/// share module state. An instance is freed when a later module replaces its module at the same address (prototype).
class ModuleInstance
{
public:
    struct Descriptor
    {
        uint64_t blockSize;
        const std::byte* blockTemplate;
        /// Set by the runtime at the first use of this copy of the module (generationOf).
        uint64_t generation;
    };

    /// The number of this copy of the module, unique in the process.
    static uint64_t generationOf(Descriptor* descriptor)
    {
        static std::atomic<uint64_t> next{1};
        std::atomic_ref<uint64_t> generation{descriptor->generation};
        auto current = generation.load(std::memory_order_acquire);
        if (current == 0) [[unlikely]]
        {
            const auto fresh = next.fetch_add(1);
            current = generation.compare_exchange_strong(current, fresh) ? fresh : current;
        }
        return current;
    }

    explicit ModuleInstance(Descriptor* descriptor) : descriptor(descriptor), generation(generationOf(descriptor))
    {
        reset.reserve();
        std::memcpy(reset.allocate(descriptor->blockSize), descriptor->blockTemplate, descriptor->blockSize);
    }

    [[nodiscard]] bool isInstanceOf(Descriptor* other) const { return other == descriptor && generationOf(other) == generation; }

    /// An instance of a module that a later module replaced at the same address.
    [[nodiscard]] bool isStaleFor(Descriptor* other) const { return other == descriptor && generationOf(other) != generation; }

    ~ModuleInstance()
    {
        munmap(reset.base, Area::Reserved);
        for (auto* memory : runtimeStates)
        {
            std::free(memory);
        }
    }

    [[nodiscard]] void* block() const { return reset.base; }

    void* allocate(const size_t size) { return reset.allocate(size); }

    /// Memory that the instance keeps but never restores (nes_udf_random_state).
    void* allocateRuntimeState(const size_t size)
    {
        runtimeStates.push_back(std::calloc(1, std::max<size_t>(size, 1)));
        return runtimeStates.back();
    }

    [[nodiscard]] bool isProtected() const { return pristine != nullptr; }

    /// After the module's initialization: keep a copy of the reset area and make it read-only.
    void protect()
    {
        protectedSize = (reset.used + PageSize - 1) & ~(PageSize - 1);
        pristine = std::make_unique<std::byte[]>(protectedSize);
        std::memcpy(pristine.get(), reset.base, protectedSize);
        if (mprotect(reset.base, protectedSize, PROT_READ) != 0)
        {
            throw std::system_error(errno, std::generic_category(), "mprotect of Python UDF module state");
        }
    }

    /// Before a call: the pages that earlier calls wrote get their values after the initialization again.
    void restore()
    {
        if (overflow)
        {
            std::memcpy(reset.base, pristine.get(), protectedSize);
            mprotect(reset.base, protectedSize, PROT_READ);
            writableCount = 0;
            overflow = false;
            return;
        }
        for (size_t index = 0; index < writableCount; ++index)
        {
            std::memcpy(writable[index], pristine.get() + (writable[index] - reset.base), PageSize);
        }
        if (writableCount > MaxWritablePages)
        {
            for (size_t index = 0; index < writableCount; ++index)
            {
                mprotect(writable[index], PageSize, PROT_READ);
            }
            writableCount = 0;
        }
    }

    /// In the SIGSEGV handler: true if the fault is a write to the read-only reset area, which is then writable.
    bool handleFault(std::byte* address)
    {
        if (pristine == nullptr || address < reset.base || address >= reset.base + protectedSize)
        {
            return false;
        }
        auto* page = reset.base + ((address - reset.base) & ~static_cast<ptrdiff_t>(PageSize - 1));
        mprotect(page, PageSize, PROT_READ | PROT_WRITE);
        if (writableCount < writable.size())
        {
            writable[writableCount++] = page;
        }
        else
        {
            mprotect(reset.base, protectedSize, PROT_READ | PROT_WRITE);
            overflow = true;
        }
        return true;
    }

private:
    static constexpr size_t PageSize = 4096;
    static constexpr size_t MaxWritablePages = 64;

    struct Area
    {
        static constexpr size_t Reserved = size_t{4} << 30;
        std::byte* base = nullptr;
        size_t used = 0;

        void reserve()
        {
            auto* memory = mmap(nullptr, Reserved, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
            if (memory == MAP_FAILED)
            {
                throw std::bad_alloc();
            }
            base = static_cast<std::byte*>(memory);
        }

        void* allocate(const size_t size)
        {
            constexpr size_t alignment = alignof(std::max_align_t);
            const auto start = (used + alignment - 1) & ~(alignment - 1);
            const auto needed = std::max<size_t>(size, 1);
            if (start + needed > Reserved)
            {
                throw std::bad_alloc();
            }
            used = start + needed;
            return base + start;
        }
    };

    Descriptor* descriptor;
    uint64_t generation;
    Area reset;
    std::vector<void*> runtimeStates;
    std::unique_ptr<std::byte[]> pristine;
    size_t protectedSize = 0;
    std::array<std::byte*, 1024> writable{};
    size_t writableCount = 0;
    bool overflow = false;
};

/// The instances of this thread, also for the SIGSEGV handler (no allocation there).
constexpr size_t MaxModuleInstancesPerThread = 256;
thread_local std::array<ModuleInstance*, MaxModuleInstancesPerThread> threadModuleInstances{};
thread_local size_t threadModuleInstanceCount = 0;
thread_local ModuleInstance* lastModuleInstance = nullptr;
/// The instance whose initialization runs on this thread: persistent allocations go to its areas.
thread_local ModuleInstance* initializingModuleInstance = nullptr;

struct sigaction previousSegvAction{};

void moduleStateFaultHandler(const int signal, siginfo_t* info, void* context)
{
    auto* address = static_cast<std::byte*>(info->si_addr);
    for (size_t index = 0; index < threadModuleInstanceCount; ++index)
    {
        if (threadModuleInstances[index]->handleFault(address))
        {
            return;
        }
    }
    if ((previousSegvAction.sa_flags & SA_SIGINFO) != 0 && previousSegvAction.sa_sigaction != nullptr)
    {
        previousSegvAction.sa_sigaction(signal, info, context);
        return;
    }
    if (previousSegvAction.sa_handler != SIG_DFL && previousSegvAction.sa_handler != SIG_IGN && previousSegvAction.sa_handler != nullptr)
    {
        previousSegvAction.sa_handler(signal);
        return;
    }
    /// The default action: the fault repeats after the return and ends the process.
    struct sigaction defaultAction{};
    defaultAction.sa_handler = SIG_DFL;
    sigaction(SIGSEGV, &defaultAction, nullptr);
}

void installModuleStateFaultHandler()
{
    static std::once_flag installed;
    std::call_once(
        installed,
        []
        {
            struct sigaction action{};
            action.sa_sigaction = moduleStateFaultHandler;
            action.sa_flags = SA_SIGINFO | SA_NODEFER;
            sigemptyset(&action.sa_mask);
            sigaction(SIGSEGV, &action, &previousSegvAction);
        });
}

/// The instance of another module than at the last call on this thread, or a new one.
[[gnu::noinline]] ModuleInstance& findModuleInstance(ModuleInstance::Descriptor* descriptor)
{
    for (size_t index = 0; index < threadModuleInstanceCount; ++index)
    {
        if (threadModuleInstances[index]->isInstanceOf(descriptor))
        {
            lastModuleInstance = threadModuleInstances[index];
            return *lastModuleInstance;
        }
    }
    /// The instances of a freed module at this address: the module is gone, so they are never used again.
    for (size_t index = 0; index < threadModuleInstanceCount;)
    {
        if (threadModuleInstances[index]->isStaleFor(descriptor))
        {
            auto* stale = threadModuleInstances[index];
            threadModuleInstances[index] = threadModuleInstances[--threadModuleInstanceCount];
            if (lastModuleInstance == stale)
            {
                lastModuleInstance = nullptr;
            }
            delete stale; /// NOLINT(cppcoreguidelines-owning-memory)
            continue;
        }
        ++index;
    }
    if (threadModuleInstanceCount == MaxModuleInstancesPerThread)
    {
        throw std::runtime_error("Too many Python UDF module instances on this thread");
    }
    installModuleStateFaultHandler();
    auto* instance = new ModuleInstance(descriptor); /// NOLINT(cppcoreguidelines-owning-memory): freed when stale (prototype)
    threadModuleInstances[threadModuleInstanceCount++] = instance;
    lastModuleInstance = instance;
    return *instance;
}

/// Each function of a UDF that uses module-level state calls this, so the usual case is inlined.
[[gnu::always_inline]] inline ModuleInstance& moduleInstance(ModuleInstance::Descriptor* descriptor)
{
    if (auto* last = lastModuleInstance; last != nullptr && last->isInstanceOf(descriptor)) [[likely]]
    {
        return *last;
    }
    return findModuleInstance(descriptor);
}

/// The memory of one UDF call, for Codon (seq_alloc) and for Numba's runtime (NRT): a region of the thread that
/// activatePythonUdfArena resets at the start of each call. An allocation is a pointer increment and a free does nothing.
/// This is correct because no object of a call outlives it: NES copies a VARSIZED result right after the call, reads an
/// error message before the next call, and module-level state is allocated persistently (persistentPythonUdfAllocation).
/// Before, the memory came from the NES arena of the input buffer, which takes a pooled buffer from the buffer manager
/// whenever its buffer is full and keeps every block until the input buffer is done (E72, E73). The region is reused by
/// every call, so it stays in the cache. An object that a UDF keeps in a global after the call was already invalid with the
/// arena, after the input buffer. Under ASan, reset() poisons the region, so such an access is reported at the next call.
class CallScratch
{
public:
    void* allocate(const size_t size)
    {
        const auto needed = alignUp(std::max<size_t>(size, 1));
        if (needed > currentChunkSize())
        {
            return allocateLarge(needed, size);
        }
        if (chunks.empty() || offset + needed > chunks[chunk].size)
        {
            if (!chunks.empty())
            {
                ++chunk;
            }
            if (chunk >= chunks.size())
            {
                chunks.emplace_back(nextChunkSize());
                chunk = chunks.size() - 1;
                ASAN_POISON_MEMORY_REGION(chunks.back().memory, chunks.back().size);
            }
            offset = 0;
        }
        auto* block = chunks[chunk].memory + offset;
        offset += needed;
        ASAN_UNPOISON_MEMORY_REGION(block, size);
        return block;
    }

    /// The last block of the current chunk grows in place if the chunk has room; other blocks move.
    void* reallocate(void* memory, const size_t newSize, const size_t oldSize)
    {
        if (memory == nullptr)
        {
            return allocate(newSize);
        }
        if (newSize <= oldSize)
        {
            return memory;
        }
        auto* const block = static_cast<std::byte*>(memory);
        if (!chunks.empty())
        {
            auto* const chunkBegin = chunks[chunk].memory;
            const auto chunkSize = chunks[chunk].size;
            const auto blockOffset = static_cast<size_t>(block - chunkBegin);
            if (block >= chunkBegin && block < chunkBegin + chunkSize && blockOffset + alignUp(std::max<size_t>(oldSize, 1)) == offset
                && blockOffset + alignUp(newSize) <= chunkSize)
            {
                offset = blockOffset + alignUp(newSize);
                ASAN_UNPOISON_MEMORY_REGION(block, newSize);
                return memory;
            }
        }
        auto* grown = allocate(newSize);
        std::memcpy(grown, memory, oldSize);
        return grown;
    }

    /// Makes the chunks and the large blocks free again and keeps them for the next call (chunks up to MaxKeptChunkBytes
    /// in total, large blocks up to MaxSpareBytes; the others are freed).
    void reset()
    {
        if (large.empty() && chunks.size() <= 1)
        {
            /// The usual case: the last call fitted into the first chunk.
            if (!chunks.empty())
            {
                ASAN_POISON_MEMORY_REGION(chunks.front().memory, chunks.front().size);
            }
            offset = 0;
            return;
        }
        for (auto& block : large)
        {
            if (spareBytes + block.size <= MaxSpareBytes)
            {
                ASAN_POISON_MEMORY_REGION(block.memory.get(), block.size);
                spareBytes += block.size;
                spare.push_back(std::move(block));
            }
        }
        large.clear();
        size_t kept = 0;
        size_t keep = 0;
        while (keep < chunks.size() && kept + chunks[keep].size <= MaxKeptChunkBytes)
        {
            kept += chunks[keep].size;
            ++keep;
        }
        keep = std::max<size_t>(keep, std::min<size_t>(chunks.size(), 1));
        chunks.erase(chunks.begin() + static_cast<std::ptrdiff_t>(keep), chunks.end());
        for (size_t index = 0; index <= chunk && index < chunks.size(); ++index)
        {
            ASAN_POISON_MEMORY_REGION(chunks[index].memory, chunks[index].size);
        }
        chunk = 0;
        offset = 0;
    }

private:
    /// The first chunk; a call per row usually needs no more. A call that needs more (an aggregate's lower over a whole
    /// window: assign_video allocated about 11 GB in one call, as a free does nothing) gets chunks of twice the size of the
    /// previous one, up to MaxChunkSize. Chunks from HugeChunkSize on are mapped with transparent huge pages: one page
    /// fault per 2 MiB instead of per 4 KiB, and no zeroing beyond the kernel's.
    static constexpr size_t ChunkSize = 256 * 1024;
    static constexpr size_t HugeChunkSize = 2 * 1024 * 1024;
    static constexpr size_t MaxChunkSize = 64 * 1024 * 1024;
    static constexpr size_t MaxKeptChunkBytes = 256 * 1024 * 1024;
    static constexpr size_t MaxSpareBytes = 256 * 1024 * 1024;

    /// A chunk: malloc'd below HugeChunkSize, else an anonymous mapping with MADV_HUGEPAGE. Neither is zeroed here.
    struct Chunk
    {
        explicit Chunk(const size_t chunkSize) : size(chunkSize), mapped(chunkSize >= HugeChunkSize)
        {
            if (mapped)
            {
                void* region = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
                if (region == MAP_FAILED)
                {
                    throw std::bad_alloc();
                }
                madvise(region, size, MADV_HUGEPAGE);
                memory = static_cast<std::byte*>(region);
            }
            else
            {
                memory = static_cast<std::byte*>(std::malloc(size)); /// NOLINT(cppcoreguidelines-no-malloc)
                if (memory == nullptr)
                {
                    throw std::bad_alloc();
                }
            }
        }

        Chunk(const Chunk&) = delete;
        Chunk& operator=(const Chunk&) = delete;

        Chunk(Chunk&& other) noexcept
            : memory(std::exchange(other.memory, nullptr)), size(std::exchange(other.size, 0)), mapped(other.mapped)
        {
        }

        Chunk& operator=(Chunk&& other) noexcept
        {
            if (this != &other)
            {
                release();
                memory = std::exchange(other.memory, nullptr);
                size = std::exchange(other.size, 0);
                mapped = other.mapped;
            }
            return *this;
        }

        ~Chunk() { release(); }

        void release()
        {
            if (memory == nullptr)
            {
                return;
            }
            ASAN_UNPOISON_MEMORY_REGION(memory, size);
            if (mapped)
            {
                munmap(memory, size);
            }
            else
            {
                std::free(memory); /// NOLINT(cppcoreguidelines-no-malloc)
            }
            memory = nullptr;
        }

        std::byte* memory = nullptr;
        size_t size = 0;
        bool mapped = false;
    };

    struct LargeBlock
    {
        std::unique_ptr<std::byte[]> memory;
        size_t size;
    };

    /// The size of the chunk that the next allocation uses (the current one, or the first chunk before any).
    [[nodiscard]] size_t currentChunkSize() const { return chunks.empty() ? ChunkSize : chunks[chunk].size; }

    [[nodiscard]] size_t nextChunkSize() const
    {
        return chunks.empty() ? ChunkSize : std::min(MaxChunkSize, std::max(ChunkSize, chunks.back().size * 2));
    }

    /// A block larger than the current chunk: the smallest spare block that fits (at most twice the size), else a new one.
    /// A UDF usually allocates the same large arrays in every call (images, model tensors), so after the first call these
    /// come from the spare blocks. Before, each call took new blocks and freed them at the end: the memory was zeroed and,
    /// once glibc had returned it to the kernel, page-faulted again in every call (2026-11-26, vision_clip pre: 54 ms of 65 ms per row).
    /// Like the chunks, a reused block is not zeroed.
    void* allocateLarge(const size_t needed, const size_t size)
    {
        auto best = spare.end();
        for (auto it = spare.begin(); it != spare.end(); ++it)
        {
            if (it->size >= needed && it->size <= 2 * needed && (best == spare.end() || it->size < best->size))
            {
                best = it;
            }
        }
        if (best != spare.end())
        {
            spareBytes -= best->size;
            large.push_back(std::move(*best));
            *best = std::move(spare.back());
            spare.pop_back();
        }
        else
        {
            large.push_back({.memory = std::make_unique_for_overwrite<std::byte[]>(needed), .size = needed});
        }
        ASAN_UNPOISON_MEMORY_REGION(large.back().memory.get(), size);
        return large.back().memory.get();
    }

    static size_t alignUp(const size_t size)
    {
        constexpr auto mask = alignof(std::max_align_t) - 1;
        return (size + mask) & ~mask;
    }

    std::vector<Chunk> chunks;
    std::vector<LargeBlock> large;
    std::vector<LargeBlock> spare;
    size_t spareBytes = 0;
    size_t chunk = 0;
    size_t offset = 0;
};

thread_local CallScratch callScratch;

void* allocatePythonUdfMemory(const size_t size)
{
    if (persistentPythonUdfAllocation)
    {
        if (initializingModuleInstance != nullptr)
        {
            /// The areas are fresh mappings: the memory is zero, as calloc's.
            return initializingModuleInstance->allocate(size);
        }
        return std::calloc(1, std::max<size_t>(size, 1));
    }
    return callScratch.allocate(size);
}
}

void activatePythonUdfArena(Arena*)
{
    callScratch.reset();
}

/// These symbols implement the subset of Codon's runtime allocation ABI supported by NES. They are resolved both by the
/// cleaned Codon LLVM module and by Codon runtime helpers such as seq_alloc_exc.
extern "C" __attribute__((visibility("default"), used)) void* seq_alloc(const size_t size)
{
    return allocatePythonUdfMemory(size);
}

extern "C" __attribute__((visibility("default"), used)) void* seq_alloc_atomic(const size_t size)
{
    return allocatePythonUdfMemory(size);
}

extern "C" __attribute__((visibility("default"), used)) void* seq_realloc(void* oldMemory, const size_t newSize, const size_t oldSize)
{
    if (persistentPythonUdfAllocation)
    {
        auto* newMemory = allocatePythonUdfMemory(newSize);
        if (oldMemory != nullptr && newSize != 0)
        {
            std::memcpy(newMemory, oldMemory, std::min(oldSize, newSize));
        }
        return newMemory;
    }
    return callScratch.reallocate(oldMemory, newSize, oldSize);
}

extern "C" __attribute__((visibility("default"), used)) void seq_free(void*)
{
    /// Individual allocations are not freed. The scratch region is reset at the start of the next call.
}

extern "C" void NRT_MemSys_set_allocator(void* (*malloc)(size_t), void* (*realloc)(void*, size_t), void (*free)(void*));

namespace
{
/// Numba's runtime (NRT) allocates each object with malloc and frees it when its reference count becomes zero. NES gives it
/// the scratch region of the call too (E73). NRT's realloc does not pass the old size, so a header before each block holds
/// it. Numba's typed dict and list call libc directly and are not affected.
struct alignas(std::max_align_t) NumbaBlockHeader
{
    size_t size;
};

void* numbaAllocate(const size_t size)
{
    auto* header = static_cast<NumbaBlockHeader*>(callScratch.allocate(sizeof(NumbaBlockHeader) + size));
    header->size = size;
    return header + 1;
}

void numbaFree(void*)
{
}

void* numbaReallocate(void* memory, const size_t size)
{
    if (memory == nullptr)
    {
        return numbaAllocate(size);
    }
    auto* header = static_cast<NumbaBlockHeader*>(memory) - 1;
    auto* moved = static_cast<NumbaBlockHeader*>(
        callScratch.reallocate(header, sizeof(NumbaBlockHeader) + size, sizeof(NumbaBlockHeader) + header->size));
    moved->size = size;
    return moved + 1;
}
}

void useArenaForNumbaRuntime()
{
    static std::once_flag installed;
    std::call_once(installed, [] { NRT_MemSys_set_allocator(numbaAllocate, numbaReallocate, numbaFree); });
}

namespace
{
/// Minimal Codon 0.19.6 runtime ABI used by compiled Python UDFs. The exception
/// unwinding code follows Codon's Apache-2.0-licensed runtime implementation.
constexpr uint64_t CodonExceptionClass = 0x6F626A0073657100ULL;

struct CodonString
{
    int64_t length;
    char* data;
};

struct CodonBacktrace
{
    void* frames;
    size_t count;
};

struct CodonTypeInfo
{
    int64_t id;
    int64_t* parentIds;
    int64_t parentIdCount;
    CodonString rawName;
};

struct CodonRttiObject
{
    void* data;
    CodonTypeInfo* type;
};

struct CodonBaseExceptionType
{
    int type;
};

struct CodonBaseException
{
    void* object;
    CodonBacktrace backtrace;
    _Unwind_Exception unwindException;
};

CodonString copyCodonString(const std::string_view value)
{
    auto* data = static_cast<char*>(allocatePythonUdfMemory(value.size()));
    if (!value.empty())
    {
        std::memcpy(data, value.data(), value.size());
    }
    return {.length = static_cast<int64_t>(value.size()), .data = data};
}

/// The number punctuation of Python's ',' format option: groups of three digits separated by ',', and '.'.
struct PythonCommaGrouping final : std::numpunct<char>
{
    [[nodiscard]] char do_thousands_sep() const override { return ','; }
    [[nodiscard]] std::string do_grouping() const override { return "\3"; }
    [[nodiscard]] char do_decimal_point() const override { return '.'; }
};

template <typename T>
/// NOLINTNEXTLINE(fuchsia-default-arguments-declarations)
CodonString formatCodonValue(const T value, const CodonString format, bool* error, const std::string_view defaultFormat = "{}")
{
    *error = false;
    try
    {
        if (format.length == 0)
        {
            return copyCodonString(fmt::vformat(defaultFormat, fmt::make_format_args(value)));
        }
        const std::string_view spec{format.data, static_cast<size_t>(format.length)};
        const std::string pattern = fmt::format("{{:{}}}", spec);
        if (spec.find('L') != std::string_view::npos)
        {
            /// Codon turns Python's ',' grouping into fmt's L: digits in groups of three, separated by ','.
            static const std::locale grouping{std::locale::classic(), new PythonCommaGrouping}; /// NOLINT(cppcoreguidelines-owning-memory)
            return copyCodonString(fmt::vformat(grouping, pattern, fmt::make_format_args(value)));
        }
        return copyCodonString(fmt::vformat(pattern, fmt::make_format_args(value)));
    }
    catch (const std::exception& exception)
    {
        *error = true;
        return copyCodonString(exception.what());
    }
}

/// repr() of a float as CPython writes it: the shortest digits that read back as the same value, in fixed notation when
/// the decimal point falls within 16 digits of the first digit (with ".0" for an integral value), else as d.ddde+XX.
std::string pythonFloatRepr(const double value)
{
    if (std::isnan(value))
    {
        return "nan";
    }
    if (std::isinf(value))
    {
        return value > 0 ? "inf" : "-inf";
    }
    std::array<char, 32> buffer{};
    const auto [end, error] = std::to_chars(buffer.data(), buffer.data() + buffer.size(), value, std::chars_format::scientific);
    INVARIANT(error == std::errc{}, "to_chars of a double cannot fail with 32 bytes");
    const std::string_view scientific{buffer.data(), end};
    const auto exponentPosition = scientific.find('e');
    const bool negative = scientific.front() == '-';
    std::string digits;
    for (const char character : scientific.substr(negative ? 1 : 0, exponentPosition - (negative ? 1 : 0)))
    {
        if (character != '.')
        {
            digits.push_back(character);
        }
    }
    /// from_chars does not accept the '+' that to_chars writes before a positive exponent.
    const auto* exponentStart = scientific.data() + exponentPosition + 1;
    exponentStart += *exponentStart == '+' ? 1 : 0;
    int exponent = 0;
    std::from_chars(exponentStart, scientific.data() + scientific.size(), exponent);
    /// The position of the decimal point after the first digit, as in CPython's format_float_short.
    const int decimalPoint = exponent + 1;
    std::string result = negative ? "-" : "";
    if (decimalPoint > -4 && decimalPoint <= 16)
    {
        if (decimalPoint <= 0)
        {
            result += "0." + std::string(static_cast<size_t>(-decimalPoint), '0') + digits;
        }
        else if (static_cast<size_t>(decimalPoint) >= digits.size())
        {
            result += digits + std::string(static_cast<size_t>(decimalPoint) - digits.size(), '0') + ".0";
        }
        else
        {
            result += digits.substr(0, decimalPoint) + "." + digits.substr(decimalPoint);
        }
        return result;
    }
    result += digits.substr(0, 1);
    if (digits.size() > 1)
    {
        result += "." + digits.substr(1);
    }
    return result + fmt::format("e{}{:02d}", exponent < 0 ? '-' : '+', std::abs(exponent));
}

/// The first code point (digit zero) of each run of ten Unicode decimal digits (category Nd, Unicode 16.0).
constexpr std::array<char32_t, 76> UnicodeDigitZeros{
    0x30, 0x660, 0x6F0, 0x7C0, 0x966, 0x9E6, 0xA66, 0xAE6, 0xB66, 0xBE6, 0xC66, 0xCE6, 0xD66, 0xDE6, 0xE50, 0xED0, 0xF20, 0x1040, 0x1090, 0x17E0, 0x1810, 0x1946, 0x19D0, 0x1A80, 0x1A90, 0x1B50, 0x1BB0, 0x1C40, 0x1C50, 0xA620, 0xA8D0, 0xA900, 0xA9D0, 0xA9F0, 0xAA50, 0xABF0, 0xFF10, 0x104A0, 0x10D30, 0x10D40, 0x11066, 0x110F0, 0x11136, 0x111D0, 0x112F0, 0x11450, 0x114D0, 0x11650, 0x116C0, 0x116D0, 0x116DA, 0x11730, 0x118E0, 0x11950, 0x11BF0, 0x11C50, 0x11D50, 0x11DA0, 0x11F50, 0x16130, 0x16A60, 0x16AC0, 0x16B50, 0x16D70, 0x1CCF0, 0x1D7CE, 0x1D7D8, 0x1D7E2, 0x1D7EC, 0x1D7F6, 0x1E140, 0x1E2F0, 0x1E4F0, 0x1E5F1, 0x1E950, 0x1FBF0};

bool isPythonSpace(const char32_t c)
{
    return (c >= 0x09 && c <= 0x0D) || (c >= 0x1C && c <= 0x20) || c == 0x85 || c == 0xA0 || c == 0x1680
        || (c >= 0x2000 && c <= 0x200A) || c == 0x2028 || c == 0x2029 || c == 0x202F || c == 0x205F || c == 0x3000;
}

/// The text of a number as Python's int() and float() read it, in the ASCII form that std::from_chars reads: without
/// surrounding whitespace, a leading '+' and the '_' between digits, and with Unicode decimal digits as ASCII digits.
/// Empty if the text is not valid UTF-8, has a '_' that is not between two digits, or has the signs "+-".
/// The result is a part of the text, or of the buffer if a character had to change.
std::optional<std::string_view> pythonNumberText(const std::string_view text, std::string& buffer)
{
    if (std::ranges::all_of(text, [](const char c) { return static_cast<unsigned char>(c) < 0x80 && c != '_'; }))
    {
        size_t begin = 0;
        size_t end = text.size();
        while (begin < end && isPythonSpace(static_cast<char32_t>(text[begin])))
        {
            ++begin;
        }
        while (end > begin && isPythonSpace(static_cast<char32_t>(text[end - 1])))
        {
            --end;
        }
        if (begin < end && text[begin] == '+')
        {
            ++begin;
            if (begin < end && text[begin] == '-')
            {
                return std::nullopt;
            }
        }
        return text.substr(begin, end - begin);
    }
    std::u32string codePoints;
    for (size_t i = 0; i < text.size();)
    {
        const auto lead = static_cast<unsigned char>(text[i]);
        const int length = lead < 0x80 ? 1 : (lead >> 5) == 0x6 ? 2 : (lead >> 4) == 0xE ? 3 : (lead >> 3) == 0x1E ? 4 : 0;
        if (length == 0 || i + length > text.size())
        {
            return std::nullopt;
        }
        char32_t c = length == 1 ? lead : lead & (0x7F >> length);
        for (int k = 1; k < length; ++k)
        {
            c = (c << 6) | (static_cast<unsigned char>(text[i + k]) & 0x3F);
        }
        i += length;
        codePoints.push_back(c);
    }
    size_t begin = 0;
    size_t end = codePoints.size();
    while (begin < end && isPythonSpace(codePoints[begin]))
    {
        ++begin;
    }
    while (end > begin && isPythonSpace(codePoints[end - 1]))
    {
        --end;
    }
    if (begin < end && codePoints[begin] == U'+')
    {
        ++begin;
        if (begin < end && codePoints[begin] == U'-')
        {
            return std::nullopt;
        }
    }
    const auto isDigitLike = [](const char32_t c) { return c < 0x80 ? std::isalnum(static_cast<int>(c)) != 0 : true; };
    buffer.clear();
    for (size_t i = begin; i < end; ++i)
    {
        const auto c = codePoints[i];
        if (c == U'_')
        {
            if (i == begin || i + 1 == end || !isDigitLike(codePoints[i - 1]) || !isDigitLike(codePoints[i + 1]))
            {
                return std::nullopt;
            }
            continue;
        }
        if (c < 0x80)
        {
            buffer.push_back(static_cast<char>(c));
            continue;
        }
        const auto zero = std::ranges::upper_bound(UnicodeDigitZeros, c);
        if (zero == UnicodeDigitZeros.begin() || c - *(zero - 1) > 9)
        {
            return std::nullopt;
        }
        buffer.push_back(static_cast<char>('0' + (c - *(zero - 1))));
    }
    return buffer;
}

template <typename T>
uintptr_t readType(const uint8_t*& position)
{
    T value;
    std::memcpy(&value, position, sizeof(value));
    position += sizeof(value);
    return static_cast<uintptr_t>(value);
}

uintptr_t readUleb128(const uint8_t*& position)
{
    uintptr_t result = 0;
    uintptr_t shift = 0;
    uint8_t byte = 0;
    do
    {
        byte = *position++;
        result |= static_cast<uintptr_t>(byte & 0x7F) << shift;
        shift += 7;
    } while ((byte & 0x80) != 0);
    return result;
}

uintptr_t readSleb128(const uint8_t*& position)
{
    uintptr_t result = 0;
    uintptr_t shift = 0;
    uint8_t byte = 0;
    do
    {
        byte = *position++;
        result |= static_cast<uintptr_t>(byte & 0x7F) << shift;
        shift += 7;
    } while ((byte & 0x80) != 0);
    if ((byte & 0x40) != 0 && shift < sizeof(result) * 8)
    {
        result |= ~uintptr_t{0} << shift;
    }
    return result;
}

constexpr uint8_t DwarfOmit = 0xFF;
constexpr uint8_t DwarfAbsolutePointer = 0x00;
constexpr uint8_t DwarfUleb128 = 0x01;
constexpr uint8_t DwarfUdata2 = 0x02;
constexpr uint8_t DwarfUdata4 = 0x03;
constexpr uint8_t DwarfUdata8 = 0x04;
constexpr uint8_t DwarfSleb128 = 0x09;
constexpr uint8_t DwarfSdata2 = 0x0A;
constexpr uint8_t DwarfSdata4 = 0x0B;
constexpr uint8_t DwarfSdata8 = 0x0C;
constexpr uint8_t DwarfPcRelative = 0x10;
constexpr uint8_t DwarfIndirect = 0x80;

unsigned encodingSize(const uint8_t encoding)
{
    if (encoding == DwarfOmit)
    {
        return 0;
    }
    switch (encoding & 0x0F)
    {
        case DwarfAbsolutePointer:
            return sizeof(uintptr_t);
        case DwarfUdata2:
        case DwarfSdata2:
            return sizeof(uint16_t);
        case DwarfUdata4:
        case DwarfSdata4:
            return sizeof(uint32_t);
        case DwarfUdata8:
        case DwarfSdata8:
            return sizeof(uint64_t);
        default:
            std::abort();
    }
}

uintptr_t readEncodedPointer(const uint8_t*& position, const uint8_t encoding)
{
    if (encoding == DwarfOmit)
    {
        return 0;
    }
    const auto* originalPosition = position;
    uintptr_t result = 0;
    switch (encoding & 0x0F)
    {
        case DwarfAbsolutePointer:
            result = readType<uintptr_t>(position);
            break;
        case DwarfUleb128:
            result = readUleb128(position);
            break;
        case DwarfSleb128:
            result = readSleb128(position);
            break;
        case DwarfUdata2:
            result = readType<uint16_t>(position);
            break;
        case DwarfUdata4:
            result = readType<uint32_t>(position);
            break;
        case DwarfUdata8:
            result = readType<uint64_t>(position);
            break;
        case DwarfSdata2:
            result = readType<int16_t>(position);
            break;
        case DwarfSdata4:
            result = readType<int32_t>(position);
            break;
        case DwarfSdata8:
            result = readType<int64_t>(position);
            break;
        default:
            std::abort();
    }
    switch (encoding & 0x70)
    {
        case DwarfAbsolutePointer:
            break;
        case DwarfPcRelative:
            result += reinterpret_cast<uintptr_t>(originalPosition);
            break;
        default:
            std::abort();
    }
    if ((encoding & DwarfIndirect) != 0)
    {
        result = *reinterpret_cast<const uintptr_t*>(result);
    }
    return result;
}

bool isCodonInstance(void* object, const int64_t type)
{
    const auto* info = static_cast<CodonRttiObject*>(object)->type;
    if (info->id == type)
    {
        return true;
    }
    for (auto* parent = info->parentIds; parent != nullptr && *parent != 0; ++parent)
    {
        if (*parent == type)
        {
            return true;
        }
    }
    return false;
}

bool matchCodonAction(
    int64_t& resultAction,
    const uint8_t typeEncoding,
    const uint8_t* classInfo,
    const uintptr_t actionEntry,
    const uint64_t exceptionClass,
    _Unwind_Exception* exceptionObject)
{
    if (exceptionObject == nullptr || exceptionClass != CodonExceptionClass)
    {
        return false;
    }
    const auto offset = -static_cast<ptrdiff_t>(offsetof(CodonBaseException, unwindException));
    auto* exception = reinterpret_cast<CodonBaseException*>(reinterpret_cast<char*>(exceptionObject) + offset);
    const auto* actionPosition = reinterpret_cast<const uint8_t*>(actionEntry);
    while (true)
    {
        const auto typeOffset = static_cast<int64_t>(readSleb128(actionPosition));
        assert(typeOffset >= 0);
        const auto* nextActionPosition = actionPosition;
        const auto nextActionOffset = static_cast<int64_t>(readSleb128(nextActionPosition));
        if (typeOffset > 0)
        {
            const auto* entry = classInfo - (typeOffset * encodingSize(typeEncoding));
            const auto pointer = readEncodedPointer(entry, typeEncoding);
            const auto type = reinterpret_cast<const CodonBaseExceptionType*>(pointer)->type;
            if (type == 0 || isCodonInstance(exception->object, type))
            {
                resultAction = type;
                return true;
            }
        }
        if (nextActionOffset == 0)
        {
            return false;
        }
        actionPosition += nextActionOffset;
    }
}

_Unwind_Reason_Code handleCodonLsda(
    const uint8_t* lsda,
    const _Unwind_Action actions,
    const uint64_t exceptionClass,
    _Unwind_Exception* exceptionObject,
    _Unwind_Context* context)
{
    if (lsda == nullptr)
    {
        return _URC_CONTINUE_UNWIND;
    }
    const auto functionStart = _Unwind_GetRegionStart(context);
    const auto pcOffset = _Unwind_GetIP(context) - 1 - functionStart;
    const auto lpStartEncoding = *lsda++;
    if (lpStartEncoding != DwarfOmit)
    {
        readEncodedPointer(lsda, lpStartEncoding);
    }
    const auto typeEncoding = *lsda++;
    const uint8_t* classInfo = nullptr;
    if (typeEncoding != DwarfOmit)
    {
        const auto classInfoOffset = readUleb128(lsda);
        classInfo = lsda + classInfoOffset;
    }
    const auto callSiteEncoding = *lsda++;
    const auto callSiteTableLength = readUleb128(lsda);
    const auto* callSiteTableEnd = lsda + callSiteTableLength;
    const auto* actionTable = callSiteTableEnd;
    while (lsda < callSiteTableEnd)
    {
        const auto start = readEncodedPointer(lsda, callSiteEncoding);
        const auto length = readEncodedPointer(lsda, callSiteEncoding);
        const auto landingPad = readEncodedPointer(lsda, callSiteEncoding);
        auto actionEntry = readUleb128(lsda);
        if (exceptionClass != CodonExceptionClass)
        {
            actionEntry = 0;
        }
        if (landingPad == 0 || pcOffset < start || pcOffset >= start + length)
        {
            continue;
        }
        if (actionEntry != 0)
        {
            actionEntry += reinterpret_cast<uintptr_t>(actionTable) - 1;
        }
        int64_t actionValue = 0;
        const auto matched
            = actionEntry != 0 && matchCodonAction(actionValue, typeEncoding, classInfo, actionEntry, exceptionClass, exceptionObject);
        if ((actions & _UA_SEARCH_PHASE) != 0)
        {
            return matched ? _URC_HANDLER_FOUND : _URC_CONTINUE_UNWIND;
        }
        _Unwind_SetGR(context, __builtin_eh_return_data_regno(0), reinterpret_cast<uintptr_t>(exceptionObject));
        _Unwind_SetGR(context, __builtin_eh_return_data_regno(1), matched ? static_cast<uintptr_t>(actionValue) : 0);
        _Unwind_SetIP(context, functionStart + landingPad);
        return _URC_INSTALL_CONTEXT;
    }
    return _URC_CONTINUE_UNWIND;
}
}

extern "C" __attribute__((visibility("default"), used)) int64_t seq_exc_offset()
{
    return -static_cast<int64_t>(offsetof(CodonBaseException, unwindException));
}

extern "C" __attribute__((visibility("default"), used)) void* seq_alloc_exc(void* object)
{
    auto* exception = static_cast<CodonBaseException*>(seq_alloc(sizeof(CodonBaseException)));
    std::memset(exception, 0, sizeof(*exception));
    exception->object = object;
    exception->unwindException.exception_class = CodonExceptionClass;
    exception->unwindException.exception_cleanup = [](_Unwind_Reason_Code, _Unwind_Exception*) { };
    return &exception->unwindException;
}

namespace
{
/// Set while a module initializer runs (codonEnsureModuleInitialized), which catches an exception that no Codon code
/// handles. seq_throw records each exception raised meanwhile: the handler cannot read a foreign (Codon) exception
/// object, and the last one raised is the one that reaches it.
thread_local bool moduleInitializationRunning = false;
thread_local const _Unwind_Exception* moduleInitializationException = nullptr;

/// "<class>: <message>" of a Codon exception object: an RTTI object whose data starts with BaseException.message. The
/// class name is the raw Codon name, e.g. "std.ipaddress.AddressValueError.0", shortened to "AddressValueError".
std::string describeCodonException(const _Unwind_Exception* unwindException)
{
    const auto* exception = reinterpret_cast<const CodonBaseException*>(
        reinterpret_cast<const char*>(unwindException) - offsetof(CodonBaseException, unwindException));
    const auto* object = static_cast<const CodonRttiObject*>(exception->object);
    if (object == nullptr || object->data == nullptr)
    {
        return "unknown exception";
    }
    const auto* message = static_cast<const CodonString*>(object->data);
    std::string name = object->type != nullptr
        ? std::string{object->type->rawName.data, static_cast<size_t>(object->type->rawName.length)}
        : std::string{"Exception"};
    /// Drops a realization suffix ".<digits>" and the module path.
    if (const auto dot = name.rfind('.'); dot != std::string::npos && dot + 1 < name.size()
        && std::ranges::all_of(name.substr(dot + 1), [](const char c) { return std::isdigit(static_cast<unsigned char>(c)) != 0; }))
    {
        name.resize(dot);
    }
    if (const auto dot = name.rfind('.'); dot != std::string::npos)
    {
        name = name.substr(dot + 1);
    }
    return fmt::format("{}: {}", name, std::string_view{message->data, static_cast<size_t>(std::max<int64_t>(message->length, 0))});
}
}

extern "C" __attribute__((visibility("default"), used, noreturn)) void seq_throw(void* exception)
{
    if (moduleInitializationRunning)
    {
        moduleInitializationException = static_cast<_Unwind_Exception*>(exception);
    }
    static_cast<void>(_Unwind_RaiseException(static_cast<_Unwind_Exception*>(exception)));
    std::abort();
}

extern "C" __attribute__((visibility("default"), used)) _Unwind_Reason_Code seq_personality(
    int, const _Unwind_Action actions, const uint64_t exceptionClass, _Unwind_Exception* exceptionObject, _Unwind_Context* context)
{
    const auto* lsda = static_cast<const uint8_t*>(_Unwind_GetLanguageSpecificData(context));
    return handleCodonLsda(lsda, actions, exceptionClass, exceptionObject, context);
}

/// int(text, base) as in Python: see pythonNumberText. *end is the end of the text if all of it is a number, else its start.
extern "C" __attribute__((visibility("default"), used)) int64_t seq_int_from_str(const CodonString string, const char** end, const int base)
{
    int64_t result = 0;
    *end = string.data;
    std::string buffer;
    const auto text = pythonNumberText(std::string_view{string.data, static_cast<size_t>(string.length)}, buffer);
    if (text.has_value() && !text->empty())
    {
        const auto conversion = std::from_chars(text->data(), text->data() + text->size(), result, base);
        if (conversion.ec == std::errc{} && conversion.ptr == text->data() + text->size())
        {
            *end = string.data + string.length;
        }
    }
    return result;
}

extern "C" __attribute__((visibility("default"), used)) CodonString seq_str_int(const int64_t value, const CodonString format, bool* error)
{
    return formatCodonValue(value, format, error);
}

extern "C" __attribute__((visibility("default"), used)) CodonString seq_str_uint(const int64_t value, const CodonString format, bool* error)
{
    return formatCodonValue(static_cast<uint64_t>(value), format, error);
}

extern "C" __attribute__((visibility("default"), used)) CodonString seq_str_float(const double value, const CodonString format, bool* error)
{
    /// Without a format spec (str, repr, f"{x}"), the float is written as CPython's repr does. With a spec, fmt formats it.
    if (format.length == 0)
    {
        *error = false;
        return copyCodonString(pythonFloatRepr(value));
    }
    return formatCodonValue(value, format, error);
}

/// A str with a format spec (f"{s:>10}", format(s, "^8")): fmt applies the spec to the text.
extern "C" __attribute__((visibility("default"), used)) CodonString seq_str_str(const CodonString value, const CodonString format, bool* error)
{
    return formatCodonValue(std::string_view{value.data, static_cast<size_t>(value.length)}, format, error);
}

/// float(text) as in Python: see pythonNumberText; decimal and exponent forms, inf, infinity and nan, no hexadecimal.
/// *end is the end of the text if all of it is a number, else its start.
extern "C" __attribute__((visibility("default"), used)) double seq_float_from_str(const CodonString string, const char** end)
{
    double result = 0.0;
    *end = string.data;
    std::string buffer;
    const auto text = pythonNumberText(std::string_view{string.data, static_cast<size_t>(string.length)}, buffer);
    if (text.has_value() && !text->empty())
    {
        const auto conversion = std::from_chars(text->data(), text->data() + text->size(), result, std::chars_format::general);
        if ((conversion.ec == std::errc{} || conversion.ec == std::errc::result_out_of_range)
            && conversion.ptr == text->data() + text->size())
        {
            if (conversion.ec == std::errc::result_out_of_range)
            {
                /// from_chars leaves the result as it was; Python gives inf or 0.0 with the sign, as strtod does.
                result = std::strtod(std::string{*text}.c_str(), nullptr);
            }
            *end = string.data + string.length;
        }
    }
    return result;
}

extern "C" __attribute__((visibility("default"), used)) void* seq_stdout()
{
    return stdout;
}

/// Referenced by Codon's module initializer (sys.stdin / sys.stderr).
extern "C" __attribute__((visibility("default"), used)) void* seq_stdin()
{
    return stdin;
}

extern "C" __attribute__((visibility("default"), used)) void* seq_stderr()
{
    return stderr;
}

/// Codon's NumPy Generator owns a lock even when the generator is local to one
/// invocation. NES does not permit Codon threading, and no UDF value may escape
/// its invocation, so these locks cannot contend in the supported POC subset.
extern "C" __attribute__((visibility("default"), used)) void* seq_lock_new()
{
    return allocatePythonUdfMemory(1);
}

extern "C" __attribute__((visibility("default"), used)) bool seq_lock_acquire(void*, bool, double)
{
    return true;
}

extern "C" __attribute__((visibility("default"), used)) void seq_lock_release(void*)
{
}

extern "C" __attribute__((visibility("default"), used)) int64_t seq_pid()
{
    return static_cast<int64_t>(::getpid());
}

extern "C" __attribute__((visibility("default"), used)) int64_t seq_time()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

extern "C" __attribute__((visibility("default"), used)) int64_t seq_time_monotonic()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
}

namespace
{
/// Runs Codon's module initializer (its top-level code, including the stdlib's module globals) once per compiled UDF
/// module. Called at the start of every invocation (see addModuleInitializationPrologue); `initialized` is a module global:
/// 0 before, 1 after a successful initialization, 2 after one that raised an exception. Returns 0, or 1 with the error in
/// `error` (Python's module import fails the same way at every import).
uint8_t codonEnsureModuleInitialized(void (*initialize)(), uint8_t* initialized, UdfErrorHolder* error)
{
    static std::mutex initializationMutex;
    /// The error of each module whose initialization failed, kept for the error holder of every later call.
    static std::unordered_map<const uint8_t*, std::string> initializationErrors;
    const auto fail = [&]
    {
        const auto& message = initializationErrors.at(initialized);
        error->errorPtr = reinterpret_cast<int8_t*>(const_cast<char*>(message.data()));
        error->errorSize = message.size();
        return uint8_t{1};
    };
    const std::atomic_ref<uint8_t> flag{*initialized};
    if (const auto state = flag.load(std::memory_order_acquire); state != 0)
    {
        if (state == 1)
        {
            return 0;
        }
        const std::scoped_lock lock{initializationMutex};
        return fail();
    }
    const std::scoped_lock lock{initializationMutex};
    if (const auto state = flag.load(std::memory_order_relaxed); state != 0)
    {
        return state == 1 ? 0 : fail();
    }

    /// Resets the allocation mode even if the initializer throws.
    struct PersistentAllocationScope
    {
        PersistentAllocationScope() { persistentPythonUdfAllocation = true; }

        ~PersistentAllocationScope() { persistentPythonUdfAllocation = false; }

        PersistentAllocationScope(const PersistentAllocationScope&) = delete;
        PersistentAllocationScope& operator=(const PersistentAllocationScope&) = delete;
    };

    std::optional<std::string> failure;
    {
        const PersistentAllocationScope scope;
        moduleInitializationRunning = true;
        moduleInitializationException = nullptr;
        /// The nearest handler, so an exception that the module's code does not handle ends here, not in a handler of the
        /// worker further up, which cannot handle a Codon exception.
        try
        {
            initialize();
        }
        catch (...)
        {
            /// std::current_exception is empty for a foreign (Codon) exception, which cannot be rethrown here.
            if (const auto current = std::current_exception())
            {
                /// A C++ exception, e.g. of a runtime function.
                try
                {
                    std::rethrow_exception(current);
                }
                catch (const std::exception& exception)
                {
                    failure = exception.what();
                }
                catch (...)
                {
                    failure = "unknown exception";
                }
            }
            else
            {
                failure = moduleInitializationException != nullptr ? describeCodonException(moduleInitializationException)
                                                                   : std::string{"unknown exception"};
            }
        }
        moduleInitializationRunning = false;
        moduleInitializationException = nullptr;
    }
    if (failure)
    {
        initializationErrors[initialized] = fmt::format("{} (raised while the UDF module was initialized)", *failure);
        flag.store(2, std::memory_order_release);
        return fail();
    }
    flag.store(1, std::memory_order_release);
    return 0;
}

/// The address of this thread's block of a module's globals (CodonModuleState.cpp).
void* codonModuleGlobals(ModuleInstance::Descriptor* descriptor)
{
    return moduleInstance(descriptor).block();
}

/// The start of every call of a Codon UDF module: initializes this thread's instance once, or restores its reset area.
uint8_t codonEnterModule(ModuleInstance::Descriptor* descriptor, void (*initialize)(), uint8_t* initialized, UdfErrorHolder* error)
{
    auto& instance = moduleInstance(descriptor);
    if (instance.isProtected())
    {
        instance.restore();
        return 0;
    }
    initializingModuleInstance = &instance;
    const auto status = codonEnsureModuleInitialized(initialize, initialized, error);
    initializingModuleInstance = nullptr;
    if (status == 0)
    {
        instance.protect();
    }
    return status;
}

/// The state of the generators of `random` and `numpy.random`, which the Codon fork allocates when the module initializes.
/// The module instance owns it but does not restore it before a call, so each call continues the generator's sequence.
void* nesUdfRandomState(const size_t size)
{
    if (initializingModuleInstance != nullptr)
    {
        return initializingModuleInstance->allocateRuntimeState(size);
    }
    return std::calloc(1, std::max<size_t>(size, 1));
}

/// round(x, n) of a float for the Codon fork's builtin round, as CPython's float.__round__: correctly rounded from the
/// exact binary value of x, ties to even. The same function as nes_float_round in the fork's runtime (runtime/lib.cpp).
/// Returns infinity when the result is too large; the caller raises OverflowError.
double nesFloatRound(const double x, const int64_t n)
{
    /// More digits after the point than any double has, and the smallest power of ten above every double.
    constexpr int64_t maxDigits = 323;
    constexpr int64_t minDigits = -308;
    if (!std::isfinite(x) || x == 0.0 || n > maxDigits)
    {
        return x;
    }
    if (n < minDigits)
    {
        return 0.0 * x;
    }
    if (n >= 0)
    {
        /// printf gives the exact decimal value, rounded with ties to even; strtod gives the nearest double.
        std::array<char, 700> buffer{};
        std::snprintf(buffer.data(), buffer.size(), "%.*f", static_cast<int>(n), x);
        return std::strtod(buffer.data(), nullptr);
    }
    /// n < 0: round the exact integer digits of |x| at position -n. The fraction of x breaks a tie upward.
    const double whole = std::trunc(std::fabs(x));
    const bool hasFraction = whole != std::fabs(x);
    std::array<char, 400> digits{};
    const int length = std::snprintf(digits.data(), digits.size(), "%.0f", whole);
    const int drop = static_cast<int>(-n);
    if (length < drop)
    {
        return std::copysign(0.0, x);
    }
    const int keep = length - drop;
    bool up = false;
    if (digits[keep] > '5')
    {
        up = true;
    }
    else if (digits[keep] == '5')
    {
        bool rest = hasFraction;
        for (int i = keep + 1; i < length && !rest; ++i)
        {
            rest = digits[i] != '0';
        }
        const int last = keep > 0 ? digits[keep - 1] - '0' : 0;
        up = rest || (last % 2 == 1);
    }
    std::array<char, 420> out{};
    int end = 0;
    if (x < 0)
    {
        out[end++] = '-';
    }
    out[end++] = '0'; /// room for a carry
    std::memcpy(out.data() + end, digits.data(), keep);
    end += keep;
    if (up)
    {
        int i = end - 1;
        while (out[i] == '9')
        {
            out[i] = '0';
            --i;
        }
        out[i] = static_cast<char>(out[i] + 1);
    }
    for (int i = 0; i < drop; ++i)
    {
        out[end++] = '0';
    }
    return std::strtod(out.data(), nullptr);
}
}

std::span<const PythonUdfRuntimeSymbol> getPythonUdfRuntimeSymbols()
{
    static const PythonUdfRuntimeSymbol symbols[]{
        {.name = "seq_alloc", .address = reinterpret_cast<void*>(&seq_alloc)},
        {.name = "seq_alloc_atomic", .address = reinterpret_cast<void*>(&seq_alloc_atomic)},
        {.name = "seq_realloc", .address = reinterpret_cast<void*>(&seq_realloc)},
        {.name = "seq_free", .address = reinterpret_cast<void*>(&seq_free)},
        {.name = "seq_exc_offset", .address = reinterpret_cast<void*>(&seq_exc_offset)},
        {.name = "seq_alloc_exc", .address = reinterpret_cast<void*>(&seq_alloc_exc)},
        {.name = "seq_throw", .address = reinterpret_cast<void*>(&seq_throw)},
        {.name = "seq_personality", .address = reinterpret_cast<void*>(&seq_personality)},
        {.name = "seq_int_from_str", .address = reinterpret_cast<void*>(&seq_int_from_str)},
        {.name = "seq_str_int", .address = reinterpret_cast<void*>(&seq_str_int)},
        {.name = "seq_str_uint", .address = reinterpret_cast<void*>(&seq_str_uint)},
        {.name = "seq_str_float", .address = reinterpret_cast<void*>(&seq_str_float)},
        {.name = "seq_str_str", .address = reinterpret_cast<void*>(&seq_str_str)},
        {.name = "seq_float_from_str", .address = reinterpret_cast<void*>(&seq_float_from_str)},
        {.name = "seq_stdout", .address = reinterpret_cast<void*>(&seq_stdout)},
        {.name = "seq_stdin", .address = reinterpret_cast<void*>(&seq_stdin)},
        {.name = "seq_stderr", .address = reinterpret_cast<void*>(&seq_stderr)},
        {.name = "seq_lock_new", .address = reinterpret_cast<void*>(&seq_lock_new)},
        {.name = "seq_lock_acquire", .address = reinterpret_cast<void*>(&seq_lock_acquire)},
        {.name = "seq_lock_release", .address = reinterpret_cast<void*>(&seq_lock_release)},
        {.name = "seq_pid", .address = reinterpret_cast<void*>(&seq_pid)},
        {.name = "seq_time", .address = reinterpret_cast<void*>(&seq_time)},
        {.name = "seq_time_monotonic", .address = reinterpret_cast<void*>(&seq_time_monotonic)},
        {.name = "nes_codon_ensure_module_initialized", .address = reinterpret_cast<void*>(&codonEnsureModuleInitialized)},
        {.name = "nes_codon_enter_module", .address = reinterpret_cast<void*>(&codonEnterModule)},
        {.name = "nes_codon_module_globals", .address = reinterpret_cast<void*>(&codonModuleGlobals)},
        {.name = "nes_udf_random_state", .address = reinterpret_cast<void*>(&nesUdfRandomState)},
        {.name = "nes_float_round", .address = reinterpret_cast<void*>(&nesFloatRound)},
        /// scipy.optimize.linear_sum_assignment of the SciPy shim: SciPy's own solver (third_party/scipy).
        {.name = "nes_linear_sum_assignment", .address = reinterpret_cast<void*>(&solve_rectangular_linear_sum_assignment)},
        /// Pure libc functions that Codon's stdlib calls directly: str.lower/upper, str search and comparison, float hashing, re's character classes.
        {.name = "tolower", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::tolower))},
        {.name = "toupper", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::toupper))},
        {.name = "memchr", .address = reinterpret_cast<void*>(static_cast<const void* (*)(const void*, int, size_t)>(&std::memchr))},
        {.name = "bcmp", .address = reinterpret_cast<void*>(&::bcmp)},
        {.name = "frexp", .address = reinterpret_cast<void*>(static_cast<double (*)(double, int*)>(&std::frexp))},
        {.name = "isalnum", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::isalnum))},
        {.name = "isalpha", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::isalpha))},
        {.name = "isdigit", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::isdigit))},
        {.name = "islower", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::islower))},
        {.name = "isspace", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::isspace))},
        {.name = "isupper", .address = reinterpret_cast<void*>(static_cast<int (*)(int)>(&::isupper))},
    };
    /// The compiler validates UDFs against PythonUdfRuntimeSymbolNames, so the table must define exactly those names.
    static const bool matchesAbi = std::ranges::equal(
        std::span{symbols} | std::views::transform([](const PythonUdfRuntimeSymbol& symbol) { return symbol.name; }),
        PythonUdfRuntimeSymbolNames);
    INVARIANT(matchesAbi, "The Python UDF runtime symbols differ from PythonUdfRuntimeSymbolNames");
    return symbols;
}
}

/// NOLINTEND(performance-no-int-to-ptr,cppcoreguidelines-avoid-do-while,modernize-avoid-c-arrays,clang-analyzer-core.NullDereference,cppcoreguidelines-pro-type-reinterpret-cast,cppcoreguidelines-pro-bounds-pointer-arithmetic,cppcoreguidelines-avoid-non-const-global-variables,readability-magic-numbers,hicpp-signed-bitwise,readability-identifier-naming)
