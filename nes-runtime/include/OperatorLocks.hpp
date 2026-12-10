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

namespace NES::OperatorLocks
{

/// Locks that an operator holds across traced code, from one runtime call to a later one of the same pipeline invocation,
/// e.g. the ASOF join, which holds its state lock for a whole input buffer.
/// An exception between the two calls skips the unlock, so the pipeline stage releases the locks that its invocation still
/// holds before the exception leaves it (see ReleaseOnExit).
using Release = void (*)(void* lock) noexcept;

/// Records a lock that the calling thread has just acquired. If the invocation throws, `release(lock)` runs on this thread.
void held(void* lock, Release release);

/// Forgets the lock that the calling thread acquired last, before the thread releases it.
void released(void* lock);

/// On destruction, releases the locks recorded after its construction that are still held, the most recent first.
class ReleaseOnExit
{
public:
    ReleaseOnExit();
    ~ReleaseOnExit();
    ReleaseOnExit(const ReleaseOnExit&) = delete;
    ReleaseOnExit(ReleaseOnExit&&) = delete;
    ReleaseOnExit& operator=(const ReleaseOnExit&) = delete;
    ReleaseOnExit& operator=(ReleaseOnExit&&) = delete;

private:
    size_t depth;
};

}
