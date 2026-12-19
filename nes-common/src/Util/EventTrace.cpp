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

#include <Util/EventTrace.hpp>

#ifdef NES_EVENT_TRACE_ENABLED

    #include <atomic>
    #include <chrono>
    #include <condition_variable>
    #include <cstdint>
    #include <functional>
    #include <mutex>
    #include <optional>
    #include <stop_token>
    #include <string>
    #include <string_view>
    #include <thread>
    #include <utility>
    #include <vector>
    #include <EventTraceBackends.hpp>
    #include <scope_guard.hpp>

namespace NES::EventTrace
{

void record(uint16_t type, Kind kind, const void* payload, uint32_t size) noexcept
{
    #ifdef NES_EVENT_TRACE_RING
    Ring::record(type, kind, payload, size);
    #endif
    #ifdef NES_EVENT_TRACE_ITT
    Itt::record(type, kind, payload, size);
    #endif
}

void writePlan([[maybe_unused]] std::string_view plan)
{
    #ifdef NES_EVENT_TRACE_RING
    Ring::writePlan(plan);
    #endif
}

namespace
{
constexpr auto SAMPLE_INTERVAL = std::chrono::milliseconds(1);

/// Samples all counters while holding the lock, so a CounterUpdater's destructor cannot return during its sample.
class Sampler
{
public:
    /// Static objects are destroyed in the reverse order of their construction. The backends' state is constructed here, before the
    /// sampler is complete, so at exit it is destroyed after the sampler thread stopped. Leaked CounterUpdaters keep that thread
    /// sampling until then.
    Sampler()
    {
    #ifdef NES_EVENT_TRACE_RING
        Ring::init();
    #endif
    #ifdef NES_EVENT_TRACE_ITT
        Itt::init();
    #endif
    }

    uint64_t add(std::string_view name, std::function<int64_t()> sample)
    {
        const std::scoped_lock lock(mutex);
        const auto id = nextId++;
        counters.push_back({.id = id, .sample = std::move(sample), .last = std::nullopt});
        /// A throwing add constructs no CounterUpdater, so no destructor removes the counter.
        SCOPE_FAIL
        {
            counters.pop_back();
        };
        if (!thread.joinable())
        {
            thread = std::jthread([this](const std::stop_token& stopToken) { run(stopToken); });
        }
        /// The backends last, so they create counters only for counters that add keeps.
    #ifdef NES_EVENT_TRACE_RING
        Ring::counterCreated(id, name);
    #endif
    #ifdef NES_EVENT_TRACE_ITT
        Itt::counterCreated(id, name);
    #endif
        return id;
    }

    /// Wakes the sampler thread, which waits while recording is off. The first samples after recording turns on are recorded, even
    /// if the values did not change.
    void recordingChanged()
    {
        {
            const std::scoped_lock lock(mutex);
            for (auto& counter : counters)
            {
                counter.last.reset();
            }
        }
        changed.notify_all();
    }

    void remove(uint64_t id)
    {
        const std::scoped_lock lock(mutex);
        std::erase_if(counters, [id](const auto& counter) { return counter.id == id; });
    #ifdef NES_EVENT_TRACE_RING
        Ring::counterDestroyed(id);
    #endif
    #ifdef NES_EVENT_TRACE_ITT
        Itt::counterDestroyed(id);
    #endif
    }

private:
    struct Counter
    {
        uint64_t id;
        std::function<int64_t()> sample;
        std::optional<int64_t> last;
    };

    void run(const std::stop_token& stopToken)
    {
        while (!stopToken.stop_requested())
        {
            {
                std::unique_lock lock(mutex);
                if (!changed.wait(lock, stopToken, [] { return isRecording(); }))
                {
                    return;
                }
            }
            std::this_thread::sleep_for(SAMPLE_INTERVAL);
            const std::scoped_lock lock(mutex);
            for (auto& counter : counters)
            {
                const auto value = counter.sample();
                if (value == counter.last)
                {
                    continue;
                }
                counter.last = value;
                instant(CounterSample{.counter = counter.id, .value = value});
            }
        }
    }

    std::mutex mutex;
    std::condition_variable_any changed;
    std::vector<Counter> counters;
    uint64_t nextId = 1;
    /// Declared last, so it stops before the members it uses are destroyed.
    std::jthread thread;
};

Sampler& sampler()
{
    static Sampler instance;
    return instance;
}
}

CounterUpdater::CounterUpdater(std::string_view name, std::function<int64_t()> sample) : id(sampler().add(name, std::move(sample)))
{
}

CounterUpdater::~CounterUpdater()
{
    sampler().remove(id);
}

namespace
{
struct QueryFilter
{
    std::mutex mutex;
    std::string text;
};

QueryFilter& queryFilter()
{
    static QueryFilter instance;
    return instance;
}
}

void setRecording(bool enabled)
{
    /// The sampler first, so the backends' state is constructed before it (see Sampler()).
    auto& instance = sampler();
    #ifdef NES_EVENT_TRACE_RING
    if (enabled)
    {
        Ring::start();
    }
    #endif
    recordingSwitch.on.store(enabled, std::memory_order_relaxed);
    instance.recordingChanged();
}

void setFilePrefix([[maybe_unused]] std::string prefix)
{
    #ifdef NES_EVENT_TRACE_RING
    Ring::setFilePrefix(std::move(prefix));
    #endif
}

void setQueryFilter(std::string filter)
{
    auto& [mutex, text] = queryFilter();
    const std::scoped_lock lock(mutex);
    text = std::move(filter);
}

bool traces(std::string_view queryDescription)
{
    auto& [mutex, text] = queryFilter();
    const std::scoped_lock lock(mutex);
    return queryDescription.contains(text);
}

}

#endif
