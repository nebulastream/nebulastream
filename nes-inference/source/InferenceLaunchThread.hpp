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

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <stop_token>
#include <thread>

namespace NES
{

/// The thread that drives the asynchronous GPU inferences (AsyncInference) of the Inference sources. A source adds a step: a
/// function that does the work that is possible now without a wait (finish ready calls, pass on done buffers, submit new rows) and
/// returns. The thread calls the steps in turn. If no step made progress, it sleeps shortly while calls are on the GPU, else it waits
/// for `wake` (a new buffer in a channel, space for results) for at most a millisecond.
///
/// By default, all sources of the process share one thread (`shared`). With NES_INFERENCE_LAUNCH_THREADS=per-model, each source
/// gets a thread of its own (`dedicated`).
class InferenceLaunchThread
{
public:
    struct StepResult
    {
        /// The step did some work: call all steps again before a wait.
        bool progress = false;
        /// Calls of the step are on the GPU: poll them again soon.
        bool inFlight = false;
        /// The step has ended: the thread removes it.
        bool done = false;
    };
    using Step = std::function<StepResult()>;

    /// The thread of all sources, or a new one for one source (NES_INFERENCE_LAUNCH_THREADS=per-model).
    static std::shared_ptr<InferenceLaunchThread> acquire();

    InferenceLaunchThread();
    ~InferenceLaunchThread();
    InferenceLaunchThread(const InferenceLaunchThread&) = delete;
    InferenceLaunchThread& operator=(const InferenceLaunchThread&) = delete;
    InferenceLaunchThread(InferenceLaunchThread&&) = delete;
    InferenceLaunchThread& operator=(InferenceLaunchThread&&) = delete;

    /// Adds a step. Returns its id for `remove`.
    size_t add(Step step);
    /// Removes a step. After the return, the thread does not run the step any more (a running call of it has ended).
    void remove(size_t id);
    /// Ends the wait of the thread: a step can make progress now.
    void wake();

private:
    void run(const std::stop_token& stopToken);

    /// Held while the thread runs steps, and while steps are added or removed.
    std::mutex stepsMutex;
    std::map<size_t, Step> steps;
    size_t nextId = 0;

    std::mutex wakeMutex;
    std::condition_variable_any wakeUp;
    bool woken = false;

    std::jthread thread;
};

}
