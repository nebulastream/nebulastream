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
#include <condition_variable>
#include <cstddef>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <thread>
#include <type_traits>
#include <utility>
#include <Async/HandoffChannel.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <Util/UUID.hpp>
#include <gtest/gtest.h>
#include <ErrorHandling.hpp>

/// NOLINTBEGIN(bugprone-unchecked-optional-access) GoogleTest fatal assertions guard optional reads
namespace NES
{
namespace
{
using PushResult = HandoffChannel::PushResult;
static_assert(!std::is_copy_constructible_v<HandoffChannel>);
static_assert(std::is_nothrow_move_constructible_v<HandoffChannel>);
static_assert(!std::is_copy_constructible_v<HandoffChannel::Sender>);
static_assert(!std::is_copy_constructible_v<HandoffChannel::Receiver>);
static_assert(std::is_nothrow_move_constructible_v<HandoffChannel::Sender>);
static_assert(std::is_nothrow_move_assignable_v<HandoffChannel::Receiver>);

class HandoffChannelTest : public testing::Test
{
protected:
    std::shared_ptr<BufferManager> bufferManager
        = BufferManager::create(4096, 0.0, BufferAlignment{64}, 8, std::make_shared<NesDefaultMemoryAllocator>());
    size_t allBuffers = bufferManager->getNumberOfAvailableBuffers();
};

TEST_F(HandoffChannelTest, BoundedFifoAndIdempotentClose)
{
    const auto one = NonZeroSize{1};
    auto [sender, receiver] = HandoffChannel::create(one);
    EXPECT_FALSE(receiver.exhausted());
    EXPECT_FALSE(receiver.tryPop());
    auto buffer = bufferManager->getBufferBlocking();
    EXPECT_EQ(sender.tryPush(buffer), PushResult::PUSHED);
    EXPECT_EQ(sender.tryPush(buffer), PushResult::FULL);
    auto received = receiver.tryPop();
    ASSERT_TRUE(received.has_value());
    EXPECT_EQ(received->getAvailableMemoryArea().data(), buffer.getAvailableMemoryArea().data());
    EXPECT_EQ(sender.tryPush(buffer), PushResult::PUSHED);
    sender.close();
    sender.close();
    EXPECT_FALSE(receiver.exhausted());
    EXPECT_TRUE(receiver.tryPop());
    EXPECT_TRUE(receiver.exhausted());
    EXPECT_FALSE(receiver.tryPop());
}

TEST_F(HandoffChannelTest, EitherEndpointCanBeClaimedFirst)
{
    const auto one = NonZeroSize{1};
    for (const bool senderFirst : {false, true})
    {
        HandoffChannel channels{one};
        std::optional<HandoffChannel::Sender> sender;
        std::optional<HandoffChannel::Receiver> receiver;
        if (senderFirst)
        {
            sender.emplace(channels.takeSender());
            EXPECT_EQ(sender->tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
            sender->close();
            sender.reset();
            receiver.emplace(channels.takeReceiver());
        }
        else
        {
            receiver.emplace(channels.takeReceiver());
            sender.emplace(channels.takeSender());
            EXPECT_EQ(sender->tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
            sender->close();
            sender.reset();
        }
        EXPECT_TRUE(receiver->tryPop());
        EXPECT_TRUE(receiver->exhausted());
    }
    {
        HandoffChannel original{one};
        auto sender = original.takeSender();
        EXPECT_EQ(sender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
        HandoffChannel moved{std::move(original)};
        EXPECT_EQ(moved.getCapacity(), one);
        auto receiver = moved.takeReceiver();
        EXPECT_TRUE(receiver.tryPop());
    }
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
}

TEST_F(HandoffChannelTest, AbortDiscardsQueuedDataAndNeverLooksLikeEos)
{
    auto [sender, receiver] = HandoffChannel::create(NonZeroSize{1});
    std::optional<HandoffChannel::Sender> owner{std::move(sender)};
    EXPECT_EQ(owner->tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    owner.reset();
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
    EXPECT_THROW(receiver.tryPop(), Exception);
    EXPECT_THROW(static_cast<void>(receiver.exhausted()), Exception);
    receiver.close();
    EXPECT_THROW(static_cast<void>(receiver.exhausted()), Exception);
}

TEST_F(HandoffChannelTest, ListenerRunsOutsideChannelLockAndWakesWeakPtrConsumerOnAbort)
{
    const auto one = NonZeroSize{1};
    {
        auto [sender, receiver] = HandoffChannel::create(one);
        std::optional<TupleBuffer> observed;
        receiver.setListener([&] { observed = receiver.tryPop(); });
        auto buffer = bufferManager->getBufferBlocking();
        EXPECT_EQ(sender.tryPush(buffer), PushResult::PUSHED);
        ASSERT_TRUE(observed.has_value());
        EXPECT_EQ(observed->getAvailableMemoryArea().data(), buffer.getAvailableMemoryArea().data());
        sender.close();
        EXPECT_TRUE(receiver.exhausted());
    }

    struct WakeState
    {
        std::mutex mutex;
        std::condition_variable_any cv;
        bool changed = false;
    };

    auto [sender, receiver] = HandoffChannel::create(one);
    std::optional<HandoffChannel::Sender> owner{std::move(sender)};
    auto wake = std::make_shared<WakeState>();
    receiver.setListener(
        [weakWake = std::weak_ptr<WakeState>(wake)]
        {
            if (const auto state = weakWake.lock())
            {
                {
                    const std::scoped_lock lock(state->mutex);
                    state->changed = true;
                }
                state->cv.notify_all();
            }
        });

    std::promise<void> started;
    std::promise<bool> result;
    auto future = result.get_future();
    std::jthread waiter(
        [&](const std::stop_token& token)
        {
            std::unique_lock lock(wake->mutex);
            started.set_value();
            wake->cv.wait(lock, token, [&] { return wake->changed; });
            lock.unlock();
            try
            {
                static_cast<void>(receiver.tryPop());
                result.set_value(false);
            }
            catch (const Exception&)
            {
                result.set_value(true);
            }
        });
    started.get_future().wait();
    owner.reset();
    EXPECT_EQ(future.wait_for(std::chrono::seconds(5)), std::future_status::ready);
    waiter.request_stop();
    waiter.join();
    EXPECT_TRUE(future.get());

    /// Releasing the consumer state makes any subsequent listener fire a safe no-op.
    auto [expiredSender, expiredReceiver] = HandoffChannel::create(one);
    expiredReceiver.setListener(
        [weakWake = std::weak_ptr<WakeState>(wake)]
        {
            if (const auto state = weakWake.lock())
            {
                state->changed = true;
            }
        });
    wake.reset();
    EXPECT_EQ(expiredSender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    expiredSender.close();
    EXPECT_TRUE(expiredReceiver.tryPop());
}

TEST_F(HandoffChannelTest, ReceiverCloseOrDestructionDropsBuffersClearsListenerAndRejectsPushes)
{
    const auto one = NonZeroSize{1};
    auto [sender, receiver] = HandoffChannel::create(one);
    size_t changes = 0;
    receiver.setListener([&] { ++changes; });
    EXPECT_EQ(sender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    EXPECT_EQ(changes, 1);
    receiver.close();
    receiver.close();
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
    EXPECT_EQ(sender.tryPush(bufferManager->getBufferBlocking()), PushResult::CONSUMER_GONE);
    sender.close();
    EXPECT_EQ(changes, 1);

    auto [secondSender, secondReceiver] = HandoffChannel::create(one);
    {
        auto owner = std::move(secondReceiver);
        EXPECT_EQ(secondSender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    }
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
    EXPECT_EQ(secondSender.tryPush(bufferManager->getBufferBlocking()), PushResult::CONSUMER_GONE);
}

TEST_F(HandoffChannelTest, ListenerObservesNormalCloseAndAbort)
{
    const auto one = NonZeroSize{1};
    auto [sender, receiver] = HandoffChannel::create(one);
    size_t changes = 0;
    receiver.setListener([&] { ++changes; });
    sender.close();
    sender.close();
    EXPECT_EQ(changes, 1);
    receiver.setListener({});

    auto [abortingSender, abortedReceiver] = HandoffChannel::create(one);
    abortedReceiver.setListener([&] { ++changes; });
    {
        auto owner = std::move(abortingSender);
    }
    EXPECT_EQ(changes, 2);
    abortedReceiver.close();
}

TEST_F(HandoffChannelTest, IncompleteClaimsCleanupUnclaimedPeer)
{
    const auto one = NonZeroSize{1};
    std::optional<HandoffChannel::Sender> sender;
    {
        HandoffChannel channels{one};
        sender.emplace(channels.takeSender());
        EXPECT_EQ(sender->tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    }
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
    EXPECT_EQ(sender->tryPush(bufferManager->getBufferBlocking()), PushResult::CONSUMER_GONE);

    std::optional<HandoffChannel::Receiver> receiver;
    {
        HandoffChannel channels{one};
        receiver.emplace(channels.takeReceiver());
    }
    EXPECT_THROW(static_cast<void>(receiver->exhausted()), Exception);

    HandoffChannel released{one};
    {
        auto temporarySender = released.takeSender();
    }
    {
        auto temporaryReceiver = released.takeReceiver();
        EXPECT_THROW(temporaryReceiver.tryPop(), Exception);
    }
}

TEST_F(HandoffChannelTest, MoveAssignmentReleasesPreviousEndpoints)
{
    const auto one = NonZeroSize{1};
    auto [firstSender, firstReceiver] = HandoffChannel::create(one);
    auto [secondSender, secondReceiver] = HandoffChannel::create(one);
    firstSender = std::move(secondSender);
    EXPECT_THROW(static_cast<void>(firstReceiver.exhausted()), Exception);
    EXPECT_EQ(firstSender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    firstReceiver = std::move(secondReceiver);
    EXPECT_TRUE(firstReceiver.tryPop());

    auto [thirdSender, thirdReceiver] = HandoffChannel::create(one);
    EXPECT_EQ(thirdSender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    thirdReceiver = std::move(firstReceiver);
    EXPECT_EQ(thirdSender.tryPush(bufferManager->getBufferBlocking()), PushResult::CONSUMER_GONE);
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
    firstSender.close();
    EXPECT_TRUE(thirdReceiver.exhausted());
}

TEST_F(HandoffChannelTest, SharedConfigurationReflectionPreservesIdentityAndCreatesFreshQueue)
{
    const auto two = NonZeroSize{2};
    auto channel = std::make_shared<HandoffChannel>(two);
    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const ReflectionContext writer{writerState};
    const auto sourceConfig = writer.reflect(channel);
    auto sender = channel->takeSender();
    auto receiver = channel->takeReceiver();
    EXPECT_EQ(sender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);

    /// Claims and queued buffers must not change the serialized definition.
    const auto sinkConfig = writer.reflect(channel);
    const auto sharedObjects = std::make_shared<SharedPointerDeserializationState>(*writerState);
    const ReflectionContext reader{sharedObjects};
    const auto sourceChannel = reader.unreflect<std::shared_ptr<HandoffChannel>>(sourceConfig);
    const auto sinkChannel = reader.unreflect<std::shared_ptr<HandoffChannel>>(sinkConfig);
    EXPECT_EQ(sourceChannel, sinkChannel);
    EXPECT_NE(sourceChannel, channel);
    EXPECT_EQ(sourceChannel->getCapacity(), two);
    const auto channels = sharedObjects->getObjects<HandoffChannel>();
    ASSERT_EQ(channels.size(), 1);
    EXPECT_EQ(channels.front(), sourceChannel);
    auto freshReceiver = sourceChannel->takeReceiver();
    EXPECT_FALSE(freshReceiver.tryPop());
    auto freshSender = sinkChannel->takeSender();
    EXPECT_EQ(freshSender.tryPush(bufferManager->getBufferBlocking()), PushResult::PUSHED);
    EXPECT_TRUE(freshReceiver.tryPop());
    EXPECT_TRUE(receiver.tryPop());

    const ReflectionContext separateReader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto separate = separateReader.unreflect<std::shared_ptr<HandoffChannel>>(sourceConfig);
    EXPECT_NE(separate, sourceChannel);

    struct ZeroCapacityWire
    {
        HandoffChannel::Id id{generateUUID()};
        size_t capacity = 0;
    };

    const auto badWire = ReflectionContext{}.reflect(ZeroCapacityWire{});
    try
    {
        static_cast<void>(ReflectionContext{}.unreflect<HandoffChannel>(badWire));
        FAIL() << "Expected CannotDeserialize for zero wire capacity";
    }
    catch (const Exception& exception)
    {
        EXPECT_EQ(exception.code(), ErrorCode::CannotDeserialize);
    }
}

TEST_F(HandoffChannelTest, SeparateFragmentDeserializationRendezvousByChannelId)
{
    const auto two = NonZeroSize{2};
    for (const bool senderFirst : {true, false})
    {
        const HandoffChannel planned{two};
        const auto wire = ReflectionContext{}.reflect(planned);

        /// Unreflecting without claiming endpoints touches no live state.
        const auto unused = ReflectionContext{}.unreflect<HandoffChannel>(wire);
        EXPECT_EQ(unused.getId(), planned.getId());

        auto producerSide = ReflectionContext{}.unreflect<HandoffChannel>(wire);
        auto consumerSide = ReflectionContext{}.unreflect<HandoffChannel>(wire);
        EXPECT_EQ(producerSide.getId(), consumerSide.getId());
        EXPECT_EQ(producerSide.getCapacity(), two);

        std::optional<HandoffChannel::Sender> sender;
        std::optional<HandoffChannel::Receiver> receiver;
        auto buffer = bufferManager->getBufferBlocking();
        if (senderFirst)
        {
            sender.emplace(producerSide.takeSender());
            EXPECT_EQ(sender->tryPush(buffer), PushResult::PUSHED);
            sender->close();
            sender.reset();
            receiver.emplace(consumerSide.takeReceiver());
        }
        else
        {
            receiver.emplace(consumerSide.takeReceiver());
            sender.emplace(producerSide.takeSender());
            EXPECT_EQ(sender->tryPush(buffer), PushResult::PUSHED);
            sender->close();
            sender.reset();
        }
        auto received = receiver->tryPop();
        ASSERT_TRUE(received.has_value());
        EXPECT_EQ(received->getAvailableMemoryArea().data(), buffer.getAvailableMemoryArea().data());
        EXPECT_TRUE(receiver->exhausted());
    }
    EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), allBuffers);
}

}
}

/// NOLINTEND(bugprone-unchecked-optional-access)
