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


#ifdef NES_EVENT_TRACE_RING

    #include <EventTraceBackends.hpp>

    #include <algorithm>
    #include <array>
    #include <atomic>
    #include <chrono>
    #include <cstddef>
    #include <cstdint>
    #include <cstdio>
    #include <cstring>
    #include <filesystem>
    #include <initializer_list>
    #include <memory>
    #include <mutex>
    #include <span>
    #include <stop_token>
    #include <string>
    #include <string_view>
    #include <system_error>
    #include <thread>
    #include <tuple>
    #include <type_traits>
    #include <utility>
    #include <vector>
    #include <pthread.h>
    #include <unistd.h>
    #include <Util/EventTrace.hpp>
    #include <cpptrace/from_current.hpp> /// NOLINT(misc-include-cleaner)
    #include <cpptrace/from_current_macros.hpp>
    #include <fmt/base.h>
    #include <fmt/format.h>
    #include <rfl/to_view.hpp>

/// File format, read by latency-trace (https://github.com/ls-1801/nes-latency-trace). All integers are little endian.
///
///   header:  "NESLAT03", pid u64, steady clock ns u64, system clock ns u64, hostname char[64]
///   schemas: count u16, then per event type:
///              id u16, name, category u8, payload size u32, field count u16,
///              per field: name, type u8 ('k' Key, 'u' uint64_t, 'i' int64_t), offset u32
///            where a name is a length u16 followed by its bytes
///   chunks:  until the end of the file: thread u16, length u32, then `length` bytes of records of that thread. The plan file
///            names each thread: `thread <thread> <OS thread id> <name>`.
///   record:  type u16, kind u8 (EventTrace::Kind), time u64, then the event's payload
namespace NES::EventTrace::Ring
{
namespace
{

constexpr size_t RING_BYTES = size_t{1} << 21U;
constexpr size_t RECORD_HEADER_BYTES = sizeof(uint16_t) + sizeof(Kind) + sizeof(uint64_t);
constexpr auto FLUSH_INTERVAL = std::chrono::milliseconds(10);
constexpr std::array<char, 8> MAGIC{'N', 'E', 'S', 'L', 'A', 'T', '0', '3'};

/// Single producer (the owning thread), single consumer (the flusher). Positions count bytes and only grow; a record that reaches
/// the end of the array continues at its start.
struct RingBuffer
{
    explicit RingBuffer(uint16_t thread) : thread(thread) { }

    uint16_t thread;
    std::array<std::byte, RING_BYTES> bytes{};
    std::atomic<size_t> head{0};
    std::atomic<size_t> tail{0};
    std::atomic<bool> alive{true};

    void put(size_t position, std::span<const std::byte> source) noexcept
    {
        const auto index = position % RING_BYTES;
        const auto first = std::min(source.size(), RING_BYTES - index);
        std::ranges::copy(source.first(first), std::span{bytes}.subspan(index).begin());
        std::ranges::copy(source.subspan(first), bytes.begin());
    }
};

template <typename T>
void append(std::string& out, T value)
{
    out.append(reinterpret_cast<const char*>(&value), sizeof(value)); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
}

void appendName(std::string& out, std::string_view name)
{
    append(out, static_cast<uint16_t>(name.size()));
    out.append(name);
}

template <typename Field>
constexpr char fieldType()
{
    if constexpr (std::is_same_v<Field, Key>)
    {
        return 'k';
    }
    else if constexpr (std::is_same_v<Field, uint64_t>)
    {
        return 'u';
    }
    else
    {
        static_assert(std::is_same_v<Field, int64_t>, "Event fields are Key, uint64_t or int64_t");
        return 'i';
    }
}

template <typename Event>
void appendSchema(std::string& out)
{
    append(out, typeId<Event>);
    appendName(out, Event::name);
    append(out, Event::category);
    append(out, payloadSize<Event>);
    if constexpr (std::is_empty_v<Event>)
    {
        append(out, uint16_t{0});
    }
    else
    {
        std::string fields;
        uint16_t count = 0;
        Event instance{};
        rfl::to_view(instance).apply(
            [&](const auto& field)
            {
                const auto* address
                    = reinterpret_cast<const std::byte*>(field.value()); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                appendName(fields, field.name());
                append(fields, fieldType<std::remove_cvref_t<decltype(*field.value())>>());
                append(
                    fields,
                    static_cast<uint32_t>(
                        address - reinterpret_cast<const std::byte*>(&instance))); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
                ++count;
            });
        append(out, count);
        out.append(fields);
    }
}

std::string schemas()
{
    std::string out;
    append(out, static_cast<uint16_t>(std::tuple_size_v<EventTypes>));
    [&]<typename... Events>(std::tuple<Events...>*) { (appendSchema<Events>(out), ...); }(static_cast<EventTypes*>(nullptr));
    return out;
}

/// The steady/system clock pair lets the stitcher align events of different processes on the system clock.
constexpr size_t HOSTNAME_BYTES = 64;
constexpr size_t FILE_HEADER_BYTES = 96;
/// pthread_getname_np needs room for 16 bytes.
constexpr size_t THREAD_NAME_BYTES = 16;

struct FileHeader
{
    std::array<char, MAGIC.size()> magic = MAGIC;
    uint64_t pid = 0;
    uint64_t steadyNs = 0;
    uint64_t systemNs = 0;
    std::array<char, HOSTNAME_BYTES> hostname{};
};

static_assert(sizeof(FileHeader) == FILE_HEADER_BYTES, "FileHeader layout is part of the file format");

uint64_t osThreadId()
{
    #ifdef __linux__
    return static_cast<uint64_t>(gettid());
    #else
    return 0;
    #endif
}

class Recorder
{
public:
    Recorder() = default;

    /// Creates the files with the prefix and starts draining the rings into them. Later calls do nothing.
    void start()
    {
        const std::scoped_lock lock(mutex);
        if (flusher.joinable())
        {
            return;
        }
        const auto base = prefix + "." + std::to_string(getpid());
        if (const auto directory = std::filesystem::path(base).parent_path(); !directory.empty())
        {
            std::error_code ignored;
            std::filesystem::create_directories(directory, ignored);
        }
        file = std::fopen((base + ".bin").c_str(), "wb"); /// NOLINT(cppcoreguidelines-owning-memory)
        planFile = std::fopen((base + ".plan").c_str(), "w"); /// NOLINT(cppcoreguidelines-owning-memory)
        if (file != nullptr)
        {
            FileHeader header;
            header.pid = static_cast<uint64_t>(getpid());
            header.steadyNs = now();
            header.systemNs
                = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
            gethostname(header.hostname.data(), header.hostname.size() - 1);
            write(file, std::as_bytes(std::span{&header, 1}));
            const auto schema = schemas();
            write(file, std::as_bytes(std::span{schema}));
        }
        for (const auto& [id, name] : counters)
        {
            writeLine(fmt::format("counter {} {}\n", id, name));
        }
        counters.clear();
        flusher = std::jthread(
            [this](const std::stop_token& stopToken)
            {
                while (!stopToken.stop_requested())
                {
                    std::this_thread::sleep_for(FLUSH_INTERVAL);
                    drain();
                }
            });
    }

    ~Recorder()
    {
        if (!flusher.joinable())
        {
            return;
        }
        flusher.request_stop();
        flusher.join();
        drain();
        for (auto* const opened : {file, planFile})
        {
            if (opened != nullptr && std::fclose(opened) != 0) /// NOLINT(cppcoreguidelines-owning-memory)
            {
                writeFailed = true;
            }
        }
        if (const auto droppedEvents = dropped.load(); droppedEvents > 0)
        {
            fmt::println(stderr, "EventTrace: dropped {} events because a ring buffer was full", droppedEvents);
        }
        if (writeFailed)
        {
            fmt::println(stderr, "EventTrace: writing the trace files with the prefix {} failed, they are incomplete", prefix);
        }
    }

    Recorder(const Recorder&) = delete;
    Recorder(Recorder&&) = delete;
    Recorder& operator=(const Recorder&) = delete;
    Recorder& operator=(Recorder&&) = delete;

    /// Called by the thread the ring belongs to. Its OS thread id and name go into the plan, so the stitcher can match the thread
    /// with OS scheduling events (scripts/trace_sched.sh).
    std::shared_ptr<RingBuffer> registerRing()
    {
        std::array<char, THREAD_NAME_BYTES> name{};
        pthread_getname_np(pthread_self(), name.data(), name.size());
        const std::scoped_lock lock(mutex);
        auto ring = std::make_shared<RingBuffer>(nextThread++);
        rings.push_back(ring);
        writeLine(fmt::format("thread {} {} {}\n", ring->thread, osThreadId(), name.data()));
        return ring;
    }

    /// Dropped before start(): the node engine writes the plans of running queries when recording turns on.
    void writePlan(std::string_view plan)
    {
        const std::scoped_lock lock(mutex);
        writeLine(plan);
    }

    void setPrefix(std::string newPrefix)
    {
        const std::scoped_lock lock(mutex);
        prefix = std::move(newPrefix);
    }

    /// Counters created before start() are named in the plan when it starts.
    void counterCreated(uint64_t id, std::string_view name)
    {
        const std::scoped_lock lock(mutex);
        if (flusher.joinable())
        {
            writeLine(fmt::format("counter {} {}\n", id, name));
        }
        else
        {
            counters.emplace_back(id, std::string(name));
        }
    }

    void counterDestroyed(uint64_t id)
    {
        const std::scoped_lock lock(mutex);
        std::erase_if(counters, [id](const auto& counter) { return counter.first == id; });
    }

    std::atomic<uint64_t> dropped{0};

private:
    /// Writes all bytes; a failed write is reported when the recorder ends.
    void write(std::FILE* target, std::span<const std::byte> data)
    {
        if (std::fwrite(data.data(), 1, data.size(), target) != data.size())
        {
            writeFailed = true;
        }
    }

    void writeLine(std::string_view text)
    {
        if (planFile != nullptr)
        {
            write(planFile, std::as_bytes(std::span{text}));
            if (std::fflush(planFile) != 0)
            {
                writeFailed = true;
            }
        }
    }

    void drain()
    {
        const std::scoped_lock lock(mutex);
        for (const auto& ring : rings)
        {
            const auto tail = ring->tail.load(std::memory_order_relaxed);
            const auto head = ring->head.load(std::memory_order_acquire);
            if (head == tail || file == nullptr)
            {
                ring->tail.store(head, std::memory_order_release);
                continue;
            }
            /// The producer publishes whole records, so a chunk always ends at a record boundary.
            const auto length = static_cast<uint32_t>(head - tail);
            write(file, std::as_bytes(std::span{&ring->thread, 1}));
            write(file, std::as_bytes(std::span{&length, 1}));
            const auto index = tail % RING_BYTES;
            const auto first = std::min<size_t>(length, RING_BYTES - index);
            const std::span bytes{ring->bytes};
            write(file, bytes.subspan(index, first));
            write(file, bytes.first(length - first));
            ring->tail.store(head, std::memory_order_release);
        }
        /// A ring of an exited thread can only be removed after its last events were drained above.
        std::erase_if(rings, [](const auto& ring) { return !ring->alive.load(); });
        if (file != nullptr && std::fflush(file) != 0)
        {
            writeFailed = true;
        }
    }

    std::mutex mutex;
    std::vector<std::shared_ptr<RingBuffer>> rings;
    uint16_t nextThread = 0;
    std::FILE* file = nullptr;
    std::FILE* planFile = nullptr;
    bool writeFailed = false;
    std::string prefix = "nes-event-trace";
    std::vector<std::pair<uint64_t, std::string>> counters;
    std::jthread flusher;
};

Recorder& recorder()
{
    static Recorder instance;
    return instance;
}

struct LocalRing
{
    std::shared_ptr<RingBuffer> ring = recorder().registerRing();
    LocalRing() = default;
    LocalRing(const LocalRing&) = delete;
    LocalRing(LocalRing&&) = delete;
    LocalRing& operator=(const LocalRing&) = delete;
    LocalRing& operator=(LocalRing&&) = delete;

    ~LocalRing() { ring->alive.store(false); }
};

/// The ring of the calling thread, or nullptr if it could not be created.
RingBuffer* localRing() noexcept
{
    RingBuffer* ring = nullptr;
    CPPTRACE_TRY
    {
        thread_local const LocalRing Local;
        ring = Local.ring.get();
    }
    CPPTRACE_CATCH(...)
    {
        ring = nullptr;
    }
    return ring;
}
}

void record(uint16_t type, Kind kind, const void* payload, uint32_t size) noexcept
{
    auto* const local = localRing();
    if (local == nullptr)
    {
        recorder().dropped.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    auto& ring = *local;
    const auto head = ring.head.load(std::memory_order_relaxed);
    const auto total = RECORD_HEADER_BYTES + size;
    if (RING_BYTES - (head - ring.tail.load(std::memory_order_acquire)) < total)
    {
        recorder().dropped.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    std::array<std::byte, RECORD_HEADER_BYTES> header; /// NOLINT(cppcoreguidelines-pro-type-member-init) fully written below
    const auto time = now();
    const std::span headerBytes{header};
    std::memcpy(headerBytes.data(), &type, sizeof(type));
    std::memcpy(headerBytes.subspan(sizeof(type)).data(), &kind, sizeof(kind));
    std::memcpy(headerBytes.subspan(sizeof(type) + sizeof(kind)).data(), &time, sizeof(time));
    ring.put(head, headerBytes);
    ring.put(head + header.size(), std::span{static_cast<const std::byte*>(payload), size});
    ring.head.store(head + total, std::memory_order_release);
}

void init()
{
    std::ignore = recorder();
}

void start()
{
    recorder().start();
}

void setFilePrefix(std::string prefix)
{
    recorder().setPrefix(std::move(prefix));
}

void writePlan(std::string_view plan)
{
    recorder().writePlan(plan);
}

void counterCreated(uint64_t id, std::string_view name)
{
    recorder().counterCreated(id, name);
}

void counterDestroyed(uint64_t id)
{
    recorder().counterDestroyed(id);
}

}

#endif
