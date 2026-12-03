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
#include <cstddef>
#include <cstdint>
#include <memory>

#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <gtest/gtest.h>
#include <PythonProcessChannel.hpp>

namespace NES
{
namespace
{
using PushResult = PythonProcessChannel::PushResult;

class PythonProcessChannelTest : public testing::Test
{
protected:
    static constexpr size_t POOLED = 256;
    std::shared_ptr<BufferManager> bufferManager
        = BufferManager::create(1U << 20U, 0.5, BufferAlignment{64}, POOLED, std::make_shared<NesDefaultMemoryAllocator>());

    /// A buffer as of a row with a VARSIZED value of `bytes`.
    TupleBuffer makeBuffer(const size_t bytes = 0)
    {
        auto buffer = bufferManager->getBufferBlocking();
        if (bytes > 0)
        {
            auto child = bufferManager->getUnpooledBuffer(bytes);
            EXPECT_TRUE(child.has_value());
            [[maybe_unused]] const auto index = buffer.storeChildBuffer(*child);
        }
        return buffer;
    }
};

TEST_F(PythonProcessChannelTest, IsFullUntilTheSourceSetsTheCapacity)
{
    PythonProcessChannel channel;
    EXPECT_EQ(channel.tryPush(makeBuffer()), PushResult::FULL);
    channel.setCapacity({.buffers = 1, .bytes = 1U << 20U, .buffersRegardlessOfBytes = 1});
    EXPECT_EQ(channel.tryPush(makeBuffer()), PushResult::PUSHED);
}

TEST_F(PythonProcessChannelTest, SmallBuffersReachTheLimitOfBuffers)
{
    PythonProcessChannel channel;
    channel.setCapacity({.buffers = 4, .bytes = 1U << 20U, .buffersRegardlessOfBytes = 1});
    for (size_t pushed = 0; pushed < 4; ++pushed)
    {
        EXPECT_EQ(channel.tryPush(makeBuffer()), PushResult::PUSHED);
    }
    EXPECT_EQ(channel.tryPush(makeBuffer()), PushResult::FULL);
    EXPECT_TRUE(channel.tryPop().buffer.has_value());
    EXPECT_EQ(channel.tryPush(makeBuffer()), PushResult::PUSHED);
}

/// The memory of the child buffers counts. With it, a few large buffers make the channel full, so that the sink slows the sources down.
TEST_F(PythonProcessChannelTest, LargeBuffersReachTheLimitOfBytes)
{
    PythonProcessChannel channel;
    channel.setCapacity({.buffers = 1000, .bytes = 100'000, .buffersRegardlessOfBytes = 1});
    size_t pushed = 0;
    while (pushed < 1000 && channel.tryPush(makeBuffer(30'000)) == PushResult::PUSHED)
    {
        ++pushed;
    }
    EXPECT_EQ(pushed, 3);
    /// A rejected buffer does not count, and a popped one does not count any more.
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::FULL);
    EXPECT_TRUE(channel.tryPop().buffer.has_value());
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::PUSHED);
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::FULL);
}

TEST_F(PythonProcessChannelTest, BuffersLargerThanTheLimitStillPass)
{
    PythonProcessChannel channel;
    channel.setCapacity({.buffers = 1000, .bytes = 10, .buffersRegardlessOfBytes = 2});
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::PUSHED);
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::PUSHED);
    EXPECT_EQ(channel.tryPush(makeBuffer(30'000)), PushResult::FULL);
    channel.close();
    EXPECT_TRUE(channel.tryPop().buffer.has_value());
    EXPECT_TRUE(channel.tryPop().buffer.has_value());
    EXPECT_TRUE(channel.tryPop().ended);
}
}
}
