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
#include <OperatorLocks.hpp>

#include <cstddef>
#include <vector>

#include <ErrorHandling.hpp>

namespace NES::OperatorLocks
{

namespace
{
struct HeldLock
{
    void* lock;
    Release release;
};

/// NOLINTNEXTLINE(cppcoreguidelines-avoid-non-const-global-variables): each thread records the locks it holds
thread_local std::vector<HeldLock> heldLocks;
}

void held(void* lock, const Release release)
{
    heldLocks.push_back(HeldLock{.lock = lock, .release = release});
}

void released(void* lock)
{
    INVARIANT(!heldLocks.empty() && heldLocks.back().lock == lock, "Operator locks are released in the reverse order of acquisition");
    heldLocks.pop_back();
}

ReleaseOnExit::ReleaseOnExit() : depth(heldLocks.size())
{
}

ReleaseOnExit::~ReleaseOnExit()
{
    while (heldLocks.size() > depth)
    {
        const auto [lock, release] = heldLocks.back();
        heldLocks.pop_back();
        release(lock);
    }
}

}
