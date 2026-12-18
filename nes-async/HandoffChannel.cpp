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

#include <Async/HandoffChannel.hpp>
#include <Util/Reflection.hpp>

#include <cstddef>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <utility>
#include <variant>
#include <Runtime/TupleBuffer.hpp>
#include <Util/NonZeroSize.hpp>
#include <Util/UUID.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace detail
{
struct ReflectedHandoffChannel
{
    HandoffChannel::Id id{HandoffChannel::Id::INVALID};
    size_t capacity = 0;
};
}

namespace
{
struct RendezvousTable
{
    std::mutex mutex;
    std::unordered_map<HandoffChannel::Id, std::variant<HandoffChannel::Sender, HandoffChannel::Receiver>> pending;
};

RendezvousTable& rendezvousTable()
{
    static RendezvousTable table;
    return table;
}
}

struct HandoffChannel::State
{
    explicit State(size_t capacity) : capacity(capacity) { }

    void checkAborted() const
    {
        if (aborted)
        {
            throw CannotReadFromSource("Handoff producer was destroyed without closing the channel");
        }
    }

    std::mutex mutex;
    std::deque<TupleBuffer> buffers;
    size_t capacity;
    bool closed = false;
    bool aborted = false;
    bool consumerGone = false;
    std::function<void()> listener;
};

std::pair<HandoffChannel::Sender, HandoffChannel::Receiver> HandoffChannel::create(const NonZeroSize capacity)
{
    auto state = std::make_shared<State>(capacity.get());
    return {Sender{state}, Receiver{state}};
}

HandoffChannel::Sender::Sender(std::shared_ptr<State> state) : state(std::move(state))
{
}

HandoffChannel::Sender::Sender(Sender&&) noexcept = default;

HandoffChannel::Sender& HandoffChannel::Sender::operator=(Sender&& other) noexcept
{
    if (this != &other)
    {
        cancel();
        state = std::move(other.state);
    }
    return *this;
}

HandoffChannel::Sender::~Sender()
{
    cancel();
}

void HandoffChannel::Sender::cancel()
{
    if (!state)
    {
        return;
    }
    std::deque<TupleBuffer> dropped;
    std::function<void()> listener;
    {
        const std::scoped_lock lock(state->mutex);
        if (!state->closed && !state->aborted)
        {
            state->aborted = true;
            dropped.swap(state->buffers);
            listener = state->listener;
        }
    }
    if (listener)
    {
        listener();
    }
}

HandoffChannel::PushResult HandoffChannel::Sender::tryPush(const TupleBuffer& buffer)
{
    PRECONDITION(state != nullptr, "Handoff sender was moved from");
    std::function<void()> listener;
    {
        const std::scoped_lock lock(state->mutex);
        PRECONDITION(!state->closed, "Handoff sender is closed");
        PRECONDITION(!state->aborted, "Handoff sender was aborted");
        if (state->consumerGone)
        {
            return PushResult::CONSUMER_GONE;
        }
        if (state->buffers.size() >= state->capacity)
        {
            return PushResult::FULL;
        }
        state->buffers.push_back(buffer);
        listener = state->listener;
    }
    if (listener)
    {
        listener();
    }
    return PushResult::PUSHED;
}

void HandoffChannel::Sender::close()
{
    PRECONDITION(state != nullptr, "Handoff sender was moved from");
    std::function<void()> listener;
    {
        const std::scoped_lock lock(state->mutex);
        if (state->closed)
        {
            return;
        }
        state->closed = true;
        listener = state->listener;
    }
    if (listener)
    {
        listener();
    }
}

HandoffChannel::Receiver::Receiver(std::shared_ptr<State> state) : state(std::move(state))
{
}

HandoffChannel::Receiver::Receiver(Receiver&&) noexcept = default;

HandoffChannel::Receiver& HandoffChannel::Receiver::operator=(Receiver&& other) noexcept
{
    if (this != &other)
    {
        if (state)
        {
            close();
        }
        state = std::move(other.state);
    }
    return *this;
}

HandoffChannel::Receiver::~Receiver()
{
    if (state)
    {
        close();
    }
}

void HandoffChannel::Receiver::close()
{
    PRECONDITION(state != nullptr, "Handoff receiver was moved from");
    std::deque<TupleBuffer> dropped;
    std::function<void()> previous;
    {
        const std::scoped_lock lock(state->mutex);
        state->consumerGone = true;
        previous = std::exchange(state->listener, {});
        dropped.swap(state->buffers);
    }
}

std::optional<TupleBuffer> HandoffChannel::Receiver::tryPop()
{
    PRECONDITION(state != nullptr, "Handoff receiver was moved from");
    const std::scoped_lock lock(state->mutex);
    state->checkAborted();
    if (state->buffers.empty())
    {
        return std::nullopt;
    }
    auto buffer = std::move(state->buffers.front());
    state->buffers.pop_front();
    return buffer;
}

bool HandoffChannel::Receiver::exhausted()
{
    PRECONDITION(state != nullptr, "Handoff receiver was moved from");
    const std::scoped_lock lock(state->mutex);
    state->checkAborted();
    return (state->closed || state->consumerGone) && state->buffers.empty();
}

void HandoffChannel::Receiver::setListener(std::function<void()> onChange)
{
    PRECONDITION(state != nullptr, "Handoff receiver was moved from");
    std::function<void()> previous;
    {
        const std::scoped_lock lock(state->mutex);
        if (!state->consumerGone)
        {
            previous = std::exchange(state->listener, std::move(onChange));
        }
    }
}

HandoffChannel::HandoffChannel(const NonZeroSize capacity) : id(generateUUID()), capacity(capacity)
{
    auto [newSender, newReceiver] = create(capacity);
    localEndpoints.emplace(LocalEndpoints{.sender = std::move(newSender), .receiver = std::move(newReceiver)});
}

HandoffChannel::HandoffChannel(Id id, const NonZeroSize capacity) : id(std::move(id)), capacity(capacity)
{
}

HandoffChannel::HandoffChannel(HandoffChannel&& other) noexcept = default;

HandoffChannel::Sender HandoffChannel::claimRendezvousSender(const Id& id, const NonZeroSize capacity)
{
    auto& table = rendezvousTable();
    const std::scoped_lock lock(table.mutex);
    if (const auto existing = table.pending.find(id); existing != table.pending.end())
    {
        auto* pendingSender = std::get_if<Sender>(&existing->second);
        PRECONDITION(pendingSender != nullptr, "Handoff sender already claimed");
        INVARIANT(pendingSender->state->capacity == capacity.get(), "Handoff channel capacity mismatch");
        auto claimed = std::move(*pendingSender);
        table.pending.erase(existing);
        return claimed;
    }
    auto [newSender, newReceiver] = create(capacity);
    table.pending.emplace(id, std::move(newReceiver));
    return std::move(newSender);
}

HandoffChannel::Receiver HandoffChannel::claimRendezvousReceiver(const Id& id, const NonZeroSize capacity)
{
    auto& table = rendezvousTable();
    const std::scoped_lock lock(table.mutex);
    if (const auto existing = table.pending.find(id); existing != table.pending.end())
    {
        auto* pendingReceiver = std::get_if<Receiver>(&existing->second);
        PRECONDITION(pendingReceiver != nullptr, "Handoff receiver already claimed");
        INVARIANT(pendingReceiver->state->capacity == capacity.get(), "Handoff channel capacity mismatch");
        auto claimed = std::move(*pendingReceiver);
        table.pending.erase(existing);
        return claimed;
    }
    auto [newSender, newReceiver] = create(capacity);
    table.pending.emplace(id, std::move(newSender));
    return std::move(newReceiver);
}

HandoffChannel::Sender HandoffChannel::takeSender()
{
    if (!localEndpoints)
    {
        return claimRendezvousSender(id, capacity);
    }
    PRECONDITION(localEndpoints->sender.has_value(), "Handoff sender already claimed");
    auto result = std::move(*localEndpoints->sender);
    localEndpoints->sender.reset();
    return result;
}

HandoffChannel::Receiver HandoffChannel::takeReceiver()
{
    if (!localEndpoints)
    {
        return claimRendezvousReceiver(id, capacity);
    }
    PRECONDITION(localEndpoints->receiver.has_value(), "Handoff receiver already claimed");
    auto result = std::move(*localEndpoints->receiver);
    localEndpoints->receiver.reset();
    return result;
}

Reflected Reflector<HandoffChannel>::operator()(const HandoffChannel& channel, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedHandoffChannel{.id = channel.getId(), .capacity = channel.getCapacity().get()});
}

HandoffChannel Unreflector<HandoffChannel>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    const auto wire = context.unreflect<detail::ReflectedHandoffChannel>(reflected);
    const auto capacity = NonZeroSize::tryCreate(wire.capacity);
    if (!capacity)
    {
        throw CannotDeserialize("Handoff channel capacity must be positive");
    }
    return HandoffChannel{wire.id, *capacity};
}

}
