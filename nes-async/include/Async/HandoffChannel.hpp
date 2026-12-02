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

#pragma once

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <utility>
#include <Identifiers/NESStrongType.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/NonZeroSize.hpp>
#include <Util/ReflectionFwd.hpp>

namespace NES
{

/// Bounded, zero-copy queue with exactly one owning endpoint on each side.
class HandoffChannel
{
    struct State;

public:
    using Id = NESStrongUUIDType<struct HandoffChannelId_>;

    enum class PushResult : uint8_t
    {
        PUSHED,
        FULL,
        CONSUMER_GONE,
    };

    static constexpr NonZeroSize DEFAULT_CAPACITY{64};

    class Sender
    {
    public:
        Sender(const Sender&) = delete;
        Sender& operator=(const Sender&) = delete;
        Sender(Sender&&) noexcept;
        Sender& operator=(Sender&&) noexcept;
        /// Destruction without close aborts the channel, rather than signalling EOS.
        ~Sender();

        /// Requires an open sender; pushing after close is a precondition violation.
        [[nodiscard]] PushResult tryPush(const TupleBuffer& buffer);
        /// Idempotent normal EOS; already queued buffers remain readable.
        void close();

    private:
        friend class HandoffChannel;
        explicit Sender(std::shared_ptr<State> state);
        void cancel();
        std::shared_ptr<State> state;
    };

    class Receiver
    {
    public:
        Receiver(const Receiver&) = delete;
        Receiver& operator=(const Receiver&) = delete;
        Receiver(Receiver&&) noexcept;
        Receiver& operator=(Receiver&&) noexcept;
        ~Receiver();

        /// Nullopt when empty; aborts throw even if buffers were queued.
        std::optional<TupleBuffer> tryPop();
        [[nodiscard]] bool exhausted();
        /// Drops queued buffers and rejects future pushes. Idempotent.
        void close();
        /// Invoked after releasing the channel lock on push, EOS, and abort. Must not block or throw.
        /// A callback snapshotted just before `setListener` or `close` may complete concurrently, so
        /// listeners must guard target lifetime (e.g. via `std::weak_ptr`).
        void setListener(std::function<void()> onChange);

    private:
        friend class HandoffChannel;
        explicit Receiver(std::shared_ptr<State> state);
        std::shared_ptr<State> state;
    };

    /// The receiver exists immediately, so sends need not wait for deployment.
    static std::pair<Sender, Receiver> create(NonZeroSize capacity);

    explicit HandoffChannel(NonZeroSize capacity);
    HandoffChannel(const HandoffChannel&) = delete;
    HandoffChannel& operator=(const HandoffChannel&) = delete;
    HandoffChannel(HandoffChannel&& other) noexcept;
    HandoffChannel& operator=(HandoffChannel&&) = delete;
    ~HandoffChannel() = default;

    /// Endpoint claims are made once, during runtime construction before execution starts.
    Sender takeSender();
    Receiver takeReceiver();

    [[nodiscard]] const Id& getId() const { return id; }

    [[nodiscard]] NonZeroSize getCapacity() const { return capacity; }

private:
    struct LocalEndpoints
    {
        std::optional<Sender> sender;
        std::optional<Receiver> receiver;
    };

    friend struct Unreflector<HandoffChannel>;
    HandoffChannel(Id id, NonZeroSize capacity);
    static Sender claimRendezvousSender(const Id& id, NonZeroSize capacity);
    static Receiver claimRendezvousReceiver(const Id& id, NonZeroSize capacity);

    Id id;
    NonZeroSize capacity;
    std::optional<LocalEndpoints> localEndpoints;
};

/// Serialize channel identity and capacity only, never live queue state.
template <>
struct Reflector<HandoffChannel>
{
    Reflected operator()(const HandoffChannel& channel, const ReflectionContext& context) const;
};

template <>
struct Unreflector<HandoffChannel>
{
    HandoffChannel operator()(const Reflected& reflected, const ReflectionContext& context) const;
};

}
