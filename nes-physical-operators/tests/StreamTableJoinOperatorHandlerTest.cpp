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
#include <StreamTableJoin/StreamTableJoinOperatorHandler.hpp>

#include <optional>
#include <thread>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <OperatorLocks.hpp>

namespace NES
{
namespace
{
class StreamTableJoinOperatorHandlerTest : public Testing::BaseUnitTest
{
protected:
    static void SetUpTestSuite() { Logger::setupLogging("StreamTableJoinOperatorHandlerTest.log", LogLevel::LOG_DEBUG); }

    /// The tests only take the state lock, so the handler never creates an index.
    StreamTableJoinOperatorHandler handler{
        {OriginId{1}},
        {OriginId{2}},
        [](AbstractBufferProvider&) -> TupleBuffer { throw TestException("no index expected"); },
        [](AbstractBufferProvider&) -> TupleBuffer { throw TestException("no index expected"); }};

    /// Takes the state lock in a task of its own thread, as a worker thread does; returns the error code if lock() throws.
    std::optional<ErrorCode> lockInOtherTask()
    {
        std::optional<ErrorCode> error;
        std::thread task(
            [this, &error]
            {
                const OperatorLocks::ReleaseOnExit releaseOperatorLocks;
                try
                {
                    handler.lock();
                    handler.unlock();
                }
                catch (const Exception& exception)
                {
                    error = exception.code();
                }
            });
        task.join();
        return error;
    }
};

TEST_F(StreamTableJoinOperatorHandlerTest, TaskReleasesTheLockItUnlocked)
{
    {
        const OperatorLocks::ReleaseOnExit releaseOperatorLocks;
        handler.lock();
        handler.unlock();
    }
    EXPECT_EQ(lockInOtherTask(), std::nullopt);
}

/// A task that fails while it holds the state lock must not leave it locked: the other worker threads would wait for it forever.
TEST_F(StreamTableJoinOperatorHandlerTest, FailedTaskReleasesTheLockAndTheStateBecomesUnusable)
{
    EXPECT_THROW(
        {
            const OperatorLocks::ReleaseOnExit releaseOperatorLocks;
            handler.lock();
            throw CannotAllocateBuffer("while the state lock is held");
        },
        Exception);
    EXPECT_EQ(lockInOtherTask(), ErrorCode::OperatorStateUnusable);
}

/// A task that throws without the state lock leaves the state usable.
TEST_F(StreamTableJoinOperatorHandlerTest, FailedTaskWithoutTheLockLeavesTheStateUsable)
{
    handler.lock();
    handler.unlock();
    EXPECT_THROW(
        {
            const OperatorLocks::ReleaseOnExit releaseOperatorLocks;
            throw CannotAllocateBuffer("without the state lock");
        },
        Exception);
    EXPECT_EQ(lockInOtherTask(), std::nullopt);
}
}
}
