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

/// Runs the fuzz oracle of SeqQueueFuzz.hpp on three versions of the queue: main (legacy), PR 2639, and the ring.
/// Only the ring has interleave points; the other two get only the OS scheduling of 2-8 threads.
/// Arguments: [first seed] [last seed, exclusive]. Output: CSV "queue,case,timestamps,passed,seeds,first error".

#include <cstdint>
#include <iostream>
#include <optional>
#include <string>
#include <LegacyNonBlockingMonotonicSeqQueue.hpp>
#include <Pr2639NonBlockingMonotonicSeqQueue.hpp>
#include <SeqQueueFuzz.hpp>

namespace
{
using namespace NES::Sequencing;

template <class Queue>
void compare(const std::string& name, uint64_t first, uint64_t last)
{
    const auto caseCount = Fuzz::suiteConfigs(0).size();
    for (size_t c = 0; c < caseCount; ++c)
    {
        uint64_t passed = 0;
        std::optional<std::string> firstError;
        for (uint64_t seed = first; seed < last; ++seed)
        {
            const auto config = Fuzz::suiteConfigs(seed).at(c);
            if (auto error = Fuzz::runCaseOn<Queue>(config))
            {
                if (!firstError)
                {
                    firstError = error;
                }
            }
            else
            {
                ++passed;
            }
        }
        std::cout << name << ',' << c << ',' << (Fuzz::suiteConfigs(0).at(c).monotonicValues ? "monotonic" : "random") << ','
                  << passed << ',' << (last - first) << ",\"" << firstError.value_or("") << "\"" << std::endl;
    }
}
}

int main(int argc, char** argv)
{
    const uint64_t first = argc > 1 ? std::stoull(argv[1]) : 1;
    const uint64_t last = argc > 2 ? std::stoull(argv[2]) : 21;
    std::cout << "queue,case,timestamps,passed,seeds,first error\n";
    compare<Legacy::NonBlockingMonotonicSeqQueue<uint64_t>>("main block 8192", first, last);
    compare<Legacy::NonBlockingMonotonicSeqQueue<uint64_t, 16>>("main block 16", first, last);
    compare<Pr2639::NonBlockingMonotonicSeqQueue<uint64_t>>("pr2639 block 8192", first, last);
    compare<Pr2639::NonBlockingMonotonicSeqQueue<uint64_t, 16>>("pr2639 block 16", first, last);
    compare<Pr2639::NonBlockingMonotonicSeqQueue<uint64_t, 2>>("pr2639 block 2", first, last);
    compare<NonBlockingMonotonicSeqQueue<uint64_t, 16, Fuzz::FuzzInterleave>>("ring capacity 16", first, last);
    return 0;
}
