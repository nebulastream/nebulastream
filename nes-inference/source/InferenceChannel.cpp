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

#include <InferenceChannel.hpp>

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <unordered_map>
#include <utility>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{
struct Registry
{
    std::mutex mutex;
    std::unordered_map<std::string, std::shared_ptr<InferenceChannel>> channels;
};

Registry& registry()
{
    static Registry instance;
    return instance;
}
}

/// Under the lock of the registry, so that a source cannot attach to a channel that a sink is removing.
InferenceChannel::Lease::Lease(std::string id, const Role role) : id(std::move(id)), role(role)
{
    auto& [mutex, channels] = registry();
    const std::scoped_lock lock(mutex);
    auto& registered = channels[this->id];
    if (registered == nullptr)
    {
        registered = std::make_shared<InferenceChannel>();
    }
    channel = registered;
    if (role == Role::SOURCE)
    {
        channel->sourceAttached = true;
    }
}

InferenceChannel::Lease::~Lease()
{
    release();
}

void InferenceChannel::Lease::release()
{
    if (!channel)
    {
        return;
    }
    {
        auto& [mutex, channels] = registry();
        const std::scoped_lock lock(mutex);
        bool closed = false;
        {
            const std::scoped_lock channelLock(channel->mutex);
            closed = channel->closed;
        }
        const bool removes = role == Role::SOURCE || (!channel->sourceAttached && !closed);
        /// A half that comes after this one may have registered a channel of its own under the same id.
        if (const auto entry = channels.find(id); removes && entry != channels.end() && entry->second == channel)
        {
            channels.erase(entry);
        }
    }
    /// Outside the lock of the registry, as dropping a buffer may run its recycler.
    if (role == Role::SOURCE)
    {
        std::deque<TupleBuffer> dropped;
        {
            const std::scoped_lock lock(channel->mutex);
            channel->consumerGone = true;
            dropped.swap(channel->queue);
        }
        channel->available.notify_all();
    }
    channel.reset();
}

InferenceChannel::PushResult InferenceChannel::tryPush(const TupleBuffer& buffer)
{
    std::function<void()> notify;
    {
        const std::scoped_lock lock(mutex);
        if (consumerGone)
        {
            return PushResult::CONSUMER_GONE;
        }
        if (queue.size() >= capacity)
        {
            refused.fetch_add(1, std::memory_order_relaxed);
            return PushResult::FULL;
        }
        queue.push_back(buffer);
        notify = listener;
    }
    available.notify_one();
    if (notify)
    {
        notify();
    }
    return PushResult::PUSHED;
}

InferenceChannel::Popped InferenceChannel::pop(const std::stop_token& stopToken)
{
    std::unique_lock lock(mutex);
    available.wait(lock, stopToken, [this] { return !queue.empty() || closed || consumerGone; });
    if (!queue.empty())
    {
        auto buffer = std::move(queue.front());
        queue.pop_front();
        return {.buffer = std::move(buffer), .ended = false, .queued = queue.size()};
    }
    return {.buffer = std::nullopt, .ended = closed || consumerGone};
}

InferenceChannel::Popped InferenceChannel::tryPop()
{
    const std::scoped_lock lock(mutex);
    if (!queue.empty())
    {
        auto buffer = std::move(queue.front());
        queue.pop_front();
        return {.buffer = std::move(buffer), .ended = false, .queued = queue.size()};
    }
    return {.buffer = std::nullopt, .ended = closed || consumerGone};
}

void InferenceChannel::setCapacity(const size_t buffers)
{
    const std::scoped_lock lock(mutex);
    PRECONDITION(capacity == 0, "The capacity of an inference channel is set once");
    capacity = buffers;
}

void InferenceChannel::close()
{
    std::function<void()> notify;
    {
        const std::scoped_lock lock(mutex);
        closed = true;
        notify = listener;
    }
    available.notify_all();
    if (notify)
    {
        notify();
    }
}

void InferenceChannel::setListener(std::function<void()> newListener)
{
    const std::scoped_lock lock(mutex);
    listener = std::move(newListener);
}

void InferenceChannel::setInputBuffers(InputBuffers newInputBuffers)
{
    const std::scoped_lock lock(mutex);
    inputBuffers = std::move(newInputBuffers);
}

InferenceChannel::InputBuffers InferenceChannel::getInputBuffers()
{
    const std::scoped_lock lock(mutex);
    return inputBuffers;
}

}
