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

#include <chrono>

#include <gtest/gtest.h>
#include <BatchesInFlight.hpp>

namespace NES
{
namespace
{
using namespace std::chrono_literals;

TEST(BatchesInFlightTest, OneBatchUntilTheFirstAnswerCameQuickly)
{
    const BatchesInFlight::Clock::time_point start{};
    BatchesInFlight batches{8};
    EXPECT_EQ(batches.limit(start), 1);
    batches.sent(true, start);
    EXPECT_EQ(batches.limit(start), 1);
    batches.answered(start + 1ms);
    EXPECT_EQ(batches.limit(start + 1ms), 8);
}

/// The time of a batch counts from when the process starts with it, not from when it was sent.
TEST(BatchesInFlightTest, WaitingBehindAnotherBatchIsNotPartOfTheTime)
{
    const BatchesInFlight::Clock::time_point start{};
    BatchesInFlight batches{8};
    batches.sent(true, start);
    batches.answered(start + 1ms);
    batches.sent(true, start + 100ms);
    batches.sent(false, start + 100ms);
    batches.answered(start + 108ms);
    EXPECT_EQ(batches.limit(start + 108ms), 8);
    batches.answered(start + 116ms);
    EXPECT_EQ(batches.limit(start + 116ms), 8);
}

TEST(BatchesInFlightTest, ALongBatchLimitsTheProcessToOneAgain)
{
    const BatchesInFlight::Clock::time_point start{};
    BatchesInFlight batches{8};
    batches.sent(true, start);
    batches.answered(start + 1ms);
    batches.sent(true, start + 1ms);
    batches.answered(start + 2s);
    EXPECT_EQ(batches.limit(start + 2s), 1);
}

/// For example the window after an empty one: the process answered the empty one at once, but works on this one for seconds.
TEST(BatchesInFlightTest, NoMoreBatchesWhileALongOneRunsAfterAQuickOne)
{
    const BatchesInFlight::Clock::time_point start{};
    BatchesInFlight batches{8};
    batches.sent(true, start);
    batches.answered(start + 1ms);
    batches.sent(true, start + 500ms);
    EXPECT_EQ(batches.limit(start + 501ms), 8);
    EXPECT_EQ(batches.limit(start + 600ms), 1);
}
}
}
