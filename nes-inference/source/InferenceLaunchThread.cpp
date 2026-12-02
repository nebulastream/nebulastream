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

#include <InferenceLaunchThread.hpp>

#include <chrono>
#include <cstddef>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string_view>
#include <utility>
#include <Thread.hpp>

namespace NES
{

std::shared_ptr<InferenceLaunchThread> InferenceLaunchThread::acquire()
{
    const char* mode = std::getenv("NES_INFERENCE_LAUNCH_THREADS"); /// NOLINT(concurrency-mt-unsafe)
    if (mode != nullptr && std::string_view(mode) == "per-model")
    {
        return std::make_shared<InferenceLaunchThread>();
    }
    /// The thread lives while a source uses it: it ends with the last query that runs a model on the GPU.
    static std::mutex mutex;
    static std::weak_ptr<InferenceLaunchThread> shared;
    const std::scoped_lock lock(mutex);
    auto thread = shared.lock();
    if (!thread)
    {
        thread = std::make_shared<InferenceLaunchThread>();
        shared = thread;
    }
    return thread;
}

InferenceLaunchThread::InferenceLaunchThread() : thread([this](const std::stop_token& stopToken) { run(stopToken); })
{
}

InferenceLaunchThread::~InferenceLaunchThread()
{
    thread.request_stop();
    wake();
    thread.join();
}

size_t InferenceLaunchThread::add(Step step)
{
    size_t id = 0;
    {
        const std::scoped_lock lock(stepsMutex);
        id = nextId++;
        steps.emplace(id, std::move(step));
    }
    wake();
    return id;
}

void InferenceLaunchThread::remove(const size_t id)
{
    const std::scoped_lock lock(stepsMutex);
    steps.erase(id);
}

void InferenceLaunchThread::wake()
{
    {
        const std::scoped_lock lock(wakeMutex);
        woken = true;
    }
    wakeUp.notify_one();
}

void InferenceLaunchThread::run(const std::stop_token& stopToken)
{
    Thread::setThreadName("InferenceLaunch");
    while (!stopToken.stop_requested())
    {
        bool progress = false;
        bool inFlight = false;
        {
            const std::scoped_lock lock(stepsMutex);
            for (auto step = steps.begin(); step != steps.end();)
            {
                const auto result = step->second();
                progress = progress || result.progress;
                inFlight = inFlight || result.inFlight;
                step = result.done ? steps.erase(step) : std::next(step);
            }
        }
        if (progress)
        {
            continue;
        }
        if (inFlight)
        {
            /// A GPU inference takes milliseconds: check the calls again shortly.
            std::this_thread::sleep_for(std::chrono::microseconds(100));
            continue;
        }
        std::unique_lock lock(wakeMutex);
        /// The timeout is a safety net: all events that let a step continue call wake.
        wakeUp.wait_for(lock, stopToken, std::chrono::milliseconds(1), [this] { return woken; });
        woken = false;
    }
}

}
