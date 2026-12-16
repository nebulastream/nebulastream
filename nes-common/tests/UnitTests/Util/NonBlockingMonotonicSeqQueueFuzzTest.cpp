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

#include <cstdint>
#include <optional>
#include <string>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include "SeqQueueFuzz.hpp"

namespace NES
{

/// Runs the thread fuzzer with its oracle (see SeqQueueFuzz.hpp) for a few seeds. Longer campaigns use the same header.
class NonBlockingMonotonicSeqQueueFuzzTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("NonBlockingMonotonicSeqQueueFuzzTest.log", LogLevel::LOG_DEBUG); }
};

TEST_F(NonBlockingMonotonicSeqQueueFuzzTest, oracleAcceptsFuzzedRuns)
{
    for (uint64_t seed = 1; seed <= 3; ++seed)
    {
        EXPECT_EQ(Sequencing::Fuzz::runSuite<1>(seed), std::nullopt);
        EXPECT_EQ(Sequencing::Fuzz::runSuite<2>(seed), std::nullopt);
        EXPECT_EQ(Sequencing::Fuzz::runSuite<16>(seed), std::nullopt);
        EXPECT_EQ(Sequencing::Fuzz::runSuite<8192>(seed), std::nullopt);
    }
}

}
