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

#include <Sequencing/EpochCompletionTracker.hpp>

#include <algorithm>
#include <cstdint>
#include <random>
#include <thread>
#include <utility>
#include <vector>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>

namespace NES
{

class EpochCompletionTrackerTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestCase()
    {
        Logger::setupLogging("EpochCompletionTrackerTest.log", LogLevel::LOG_DEBUG);
        NES_DEBUG("Setup EpochCompletionTrackerTest test class.");
    }
};

TEST_F(EpochCompletionTrackerTest, EmptyTrackerIsNotComplete)
{
    const Sequencing::EpochCompletionTracker tracker;
    EXPECT_FALSE(tracker.allComplete());
    EXPECT_FALSE(tracker.isComplete(1));
}

TEST_F(EpochCompletionTrackerTest, InOrderCompletesWithLast)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, false);
    tracker.insert(1, 1, false);
    EXPECT_FALSE(tracker.isComplete(1));
    tracker.insert(1, 2, true);
    EXPECT_TRUE(tracker.isComplete(1));
    EXPECT_TRUE(tracker.allComplete());
}

TEST_F(EpochCompletionTrackerTest, GapPreventsCompletion)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, false);
    tracker.insert(1, 2, false);
    tracker.insert(1, 3, true);
    EXPECT_FALSE(tracker.isComplete(1));
    tracker.insert(1, 1, false);
    EXPECT_TRUE(tracker.isComplete(1));
}

TEST_F(EpochCompletionTrackerTest, LastArrivesFirst)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 3, true);
    tracker.insert(1, 1, false);
    tracker.insert(1, 2, false);
    EXPECT_FALSE(tracker.isComplete(1));
    tracker.insert(1, 0, false);
    EXPECT_TRUE(tracker.isComplete(1));
}

TEST_F(EpochCompletionTrackerTest, DuplicatesAreIgnored)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 2, false);
    tracker.insert(1, 2, false);
    tracker.insert(1, 0, false);
    tracker.insert(1, 0, false);
    tracker.insert(1, 3, true);
    EXPECT_FALSE(tracker.isComplete(1));
    tracker.insert(1, 1, false);
    EXPECT_TRUE(tracker.isComplete(1));
}

TEST_F(EpochCompletionTrackerTest, AllOriginsMustComplete)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, true);
    tracker.insert(2, 1, true);
    EXPECT_TRUE(tracker.isComplete(1));
    EXPECT_FALSE(tracker.isComplete(2));
    EXPECT_FALSE(tracker.allComplete());
    tracker.insert(2, 0, false);
    EXPECT_TRUE(tracker.allComplete());
}

TEST_F(EpochCompletionTrackerTest, ExpectedOriginsMustAllBeKnown)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, true);
    EXPECT_TRUE(tracker.allComplete(1));
    EXPECT_FALSE(tracker.allComplete(2));
    tracker.insert(2, 0, true);
    EXPECT_TRUE(tracker.allComplete(2));
}

TEST_F(EpochCompletionTrackerTest, RemovedOriginIsIgnored)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, true);
    tracker.insert(2, 1, true);
    EXPECT_FALSE(tracker.allComplete(1));
    tracker.remove(2);
    EXPECT_TRUE(tracker.allComplete(1));
    /// In-flight timestamps of the removed origin do not bring it back.
    tracker.insert(2, 0, false);
    EXPECT_TRUE(tracker.allComplete(1));
}

TEST_F(EpochCompletionTrackerTest, ResetKeepsKnownOrigins)
{
    Sequencing::EpochCompletionTracker tracker;
    tracker.insert(1, 0, true);
    tracker.insert(2, 0, true);
    EXPECT_TRUE(tracker.allComplete());

    tracker.reset();
    EXPECT_FALSE(tracker.isComplete(1));
    EXPECT_FALSE(tracker.allComplete());

    /// Origin 2 is still known, so origin 1 alone does not complete the new epoch.
    tracker.insert(1, 0, true);
    EXPECT_FALSE(tracker.allComplete());
    tracker.insert(2, 0, true);
    EXPECT_TRUE(tracker.allComplete());
}

TEST_F(EpochCompletionTrackerTest, ConcurrentShuffledInsertion)
{
    constexpr uint64_t numberOfOrigins = 4;
    constexpr uint64_t timestampsPerOrigin = 10000;
    constexpr uint64_t numberOfThreads = 8;

    std::vector<std::pair<uint64_t, uint64_t>> stamps;
    for (uint64_t origin = 1; origin <= numberOfOrigins; ++origin)
    {
        for (uint64_t ts = 0; ts < timestampsPerOrigin; ++ts)
        {
            stamps.emplace_back(origin, ts);
        }
    }
    std::mt19937_64 rng(42);
    std::ranges::shuffle(stamps, rng);

    Sequencing::EpochCompletionTracker tracker;
    {
        std::vector<std::jthread> threads;
        for (uint64_t thread = 0; thread < numberOfThreads; ++thread)
        {
            threads.emplace_back(
                [&, thread]
                {
                    for (size_t i = thread; i < stamps.size(); i += numberOfThreads)
                    {
                        const auto [origin, ts] = stamps[i];
                        tracker.insert(origin, ts, ts == timestampsPerOrigin - 1);
                    }
                });
        }
    }
    EXPECT_TRUE(tracker.allComplete());
}

}
