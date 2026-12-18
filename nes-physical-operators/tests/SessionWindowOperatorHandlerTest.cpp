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

#include <Aggregation/SessionWindowOperatorHandler.hpp>

#include <memory>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <SliceStore/DefaultTimeBasedSliceStore.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <SliceCacheConfiguration.hpp>

namespace NES
{
namespace
{
class SessionWindowOperatorHandlerTest : public Testing::BaseUnitTest
{
protected:
    static void SetUpTestSuite() { Logger::setupLogging("SessionWindowOperatorHandlerTest.log", LogLevel::LOG_DEBUG); }

    std::shared_ptr<BufferManager> buffers
        = BufferManager::create(65536, 0.5, BufferAlignment{64}, 512, std::make_shared<NesDefaultMemoryAllocator>());
    SessionWindowOperatorHandler handler{
        {OriginId{1}}, 0, OriginId{2}, std::make_unique<DefaultTimeBasedSliceStore>(10, 10, SliceCacheConfiguration{false, 0})};
    TupleBuffer previous;
    TupleBuffer current;
};
}

TEST_F(SessionWindowOperatorHandlerTest, AppliesCompletedSlicesInOrderWithOneActiveWorker)
{
    const auto first = buffers->getBufferBlocking();
    const auto second = buffers->getBufferBlocking();
    const auto third = buffers->getBufferBlocking();
    EXPECT_FALSE(handler.enqueue(SequenceNumber{3}, Timestamp{10}, second));
    EXPECT_FALSE(handler.enqueue(SequenceNumber{2}, Timestamp{10}, {}));
    ASSERT_TRUE(handler.enqueue(SequenceNumber{1}, Timestamp{0}, first));
    ASSERT_TRUE(handler.next(previous, current));
    EXPECT_EQ(previous.getAvailableMemoryArea().data(), first.getAvailableMemoryArea().data());
    EXPECT_EQ(current.getAvailableMemoryArea().data(), second.getAvailableMemoryArea().data());

    EXPECT_FALSE(handler.enqueue(SequenceNumber{4}, Timestamp{20}, third));
    ASSERT_TRUE(handler.next(previous, current));
    EXPECT_EQ(previous.getAvailableMemoryArea().data(), second.getAvailableMemoryArea().data());
    EXPECT_EQ(current.getAvailableMemoryArea().data(), third.getAvailableMemoryArea().data());
    EXPECT_FALSE(handler.next(previous, current));

    ASSERT_TRUE(handler.enqueue(SequenceNumber{5}, Timestamp{Timestamp::INFINITE_VALUE}, {}));
    ASSERT_TRUE(handler.next(previous, current));
    EXPECT_EQ(previous.getAvailableMemoryArea().data(), third.getAvailableMemoryArea().data());
    EXPECT_TRUE(!current);
    EXPECT_FALSE(handler.next(previous, current));
}

TEST_F(SessionWindowOperatorHandlerTest, FlushesOnceWhenWatermarkPassesAnEmptySlice)
{
    ASSERT_TRUE(handler.enqueue(SequenceNumber{1}, Timestamp{0}, buffers->getBufferBlocking()));
    EXPECT_FALSE(handler.next(previous, current));
    ASSERT_TRUE(handler.enqueue(SequenceNumber{2}, Timestamp{10}, {}));
    EXPECT_FALSE(handler.next(previous, current));
    ASSERT_TRUE(handler.enqueue(SequenceNumber{3}, Timestamp{20}, {}));
    ASSERT_TRUE(handler.next(previous, current));
    EXPECT_FALSE(!previous);
    EXPECT_TRUE(!current);
    EXPECT_FALSE(handler.next(previous, current));
    ASSERT_TRUE(handler.enqueue(SequenceNumber{4}, Timestamp{Timestamp::INFINITE_VALUE}, {}));
    EXPECT_FALSE(handler.next(previous, current));
}

}
