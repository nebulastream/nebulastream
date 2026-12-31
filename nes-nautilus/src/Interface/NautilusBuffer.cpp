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


#include <Interface/NautilusBuffer.hpp>

#include <cstddef>
#include <cstdint>
#include <utility>
#include <variant>
#include <Interface/NESStrongTypeRef.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Overloaded.hpp>
#include <nautilus/effects.hpp>
#include <ErrorHandling.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_details.hpp>
#include <val_ptr.hpp>
#include <val_std.hpp>

namespace NES
{
nautilus::val<int8_t*> OwnedNautilusBuffer::data()
{
    return nautilus::invoke<nautilus::readonly, nautilus::arg_mem_only, nautilus::no_throw>(
        +[](NES::TupleBuffer* buffer) { return buffer->getAvailableMemoryArea<int8_t>().data(); }, &buffer);
}

nautilus::val<const int8_t*> OwnedNautilusBuffer::data() const
{
    return nautilus::invoke<nautilus::readonly, nautilus::arg_mem_only, nautilus::no_throw>(
        +[](const NES::TupleBuffer* buffer) { return buffer->getAvailableMemoryArea<int8_t>().data(); }, asArg());
}

nautilus::val<size_t> OwnedNautilusBuffer::getNumberOfRecords() const
{
    return nautilus::invoke<nautilus::readonly, nautilus::no_throw>(
        +[](const NES::TupleBuffer* buffer)
        {
            INVARIANT(buffer->getAvailableMemoryArea<>().data() != nullptr, "Buffer is invalid for NautilusBuffer:getNumberOfRecords()");
            return buffer->getNumberOfTuples();
        },
        asArg());
}

/// NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved): && signals ownership transfer; the nautilus tracer only needs the buffer's address.
nautilus::val<ChildBufferIndex> OwnedNautilusBuffer::storeChild(OwnedNautilusBuffer&& child)
{
    return nautilus::val<ChildBufferIndex>{nautilus::invoke<nautilus::no_throw>(
        +[](NES::TupleBuffer* buffer, NES::TupleBuffer* child) { return buffer->storeChildBuffer(*child).getRawValue(); },
        &buffer,
        &child.buffer)};
}

/// NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved): && signals ownership transfer; the nautilus tracer only needs the buffer's address.
nautilus::val<ChildBufferIndex> OwnedNautilusBuffer::storeChild(BorrowedNautilusBuffer&& child)
{
    return nautilus::val<ChildBufferIndex>{nautilus::invoke<nautilus::no_throw>(
        +[](NES::TupleBuffer* buffer, NES::TupleBuffer* child) { return buffer->storeChildBuffer(*child).getRawValue(); },
        &buffer,
        child.asArg())};
}

OwnedNautilusBuffer OwnedNautilusBuffer::getChild(const nautilus::val<ChildBufferIndex>& index) const
{
    OwnedNautilusBuffer child;
    nautilus::invoke<nautilus::no_throw>(
        +[](const TupleBuffer* self, TupleBuffer* child, ChildBufferIndex index) { *child = self->loadChildBuffer(index); },
        asArg(),
        child.asArg(),
        index);
    return child;
}

nautilus::val<bool> OwnedNautilusBuffer::isValid() const
{
    return nautilus::invoke<nautilus::readonly, nautilus::arg_mem_only, nautilus::no_throw>(
        +[](const NES::TupleBuffer* buffer) { return buffer->getAvailableMemoryArea<>().data() != nullptr; }, asArg());
}

nautilus::val<const NES::TupleBuffer*> OwnedNautilusBuffer::asArg() const&
{
    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-const-cast): nautilus::val has no const-qualified conversion; we widen back to const through the return type.
    return &const_cast<nautilus::val<NES::TupleBuffer>&>(buffer);
}

nautilus::val<NES::TupleBuffer*> OwnedNautilusBuffer::asArg() &
{
    return &buffer;
}

OwnedNautilusBuffer::operator BorrowedNautilusBuffer() const&
{
    return BorrowedNautilusBuffer::from(asArg());
}

BorrowedNautilusBuffer::BorrowedNautilusBuffer(const nautilus::val<NES::TupleBuffer*>& buffer) : buffer(buffer)
{
}

BorrowedNautilusBuffer BorrowedNautilusBuffer::from(const nautilus::val<const TupleBuffer*>& originalBuffer)
{
    return BorrowedNautilusBuffer{static_cast<nautilus::val<TupleBuffer*>>(originalBuffer)};
}

nautilus::val<int8_t*> BorrowedNautilusBuffer::data()
{
    return nautilus::invoke<nautilus::readonly, nautilus::arg_mem_only, nautilus::no_throw>(
        +[](NES::TupleBuffer* buffer) { return buffer->getAvailableMemoryArea<int8_t>().data(); }, buffer);
}

nautilus::val<const int8_t*> BorrowedNautilusBuffer::data() const
{
    return nautilus::invoke<nautilus::readonly, nautilus::arg_mem_only, nautilus::no_throw>(
        +[](const NES::TupleBuffer* buffer) { return buffer->getAvailableMemoryArea<int8_t>().data(); }, buffer);
}

nautilus::val<size_t> BorrowedNautilusBuffer::getNumberOfRecords() const
{
    return nautilus::invoke<nautilus::readonly, nautilus::no_throw>(
        +[](const NES::TupleBuffer* buffer) { return buffer->getNumberOfTuples(); }, buffer);
}

OwnedNautilusBuffer BorrowedNautilusBuffer::getChild(const nautilus::val<ChildBufferIndex>& index) const
{
    OwnedNautilusBuffer child;
    nautilus::invoke<nautilus::no_throw>(
        +[](TupleBuffer* self, TupleBuffer* child, ChildBufferIndex index) { *child = self->loadChildBuffer(index); },
        buffer,
        child.asArg(),
        index);
    return child;
}

OwnedNautilusBuffer BorrowedNautilusBuffer::getChild(const nautilus::val<uint64_t>& index) const
{
    return getChild(nautilus::val<ChildBufferIndex>{static_cast<nautilus::val<uint32_t>>(index)});
}

OwnedNautilusBuffer BorrowedNautilusBuffer::getChildFromIndexAddress(const nautilus::val<uint32_t*>& indexAddress) const
{
    OwnedNautilusBuffer child;
    nautilus::invoke<nautilus::no_throw>(
        +[](const TupleBuffer* self, TupleBuffer* child, const uint32_t* indexPtr)
        { *child = self->loadChildBuffer(ChildBufferIndex{*indexPtr}); },
        buffer,
        child.asArg(),
        indexAddress);
    return child;
}

/// NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved): && signals ownership transfer; the nautilus tracer only needs the buffer's address.
nautilus::val<ChildBufferIndex> BorrowedNautilusBuffer::storeChild(OwnedNautilusBuffer&& child)
{
    return nautilus::val<ChildBufferIndex>{nautilus::invoke<nautilus::no_throw>(
        +[](TupleBuffer* self, TupleBuffer* child) { return self->storeChildBuffer(*child).getRawValue(); }, buffer, child.asArg())};
}

/// NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved): && signals ownership transfer; the nautilus tracer only needs the buffer's address.
nautilus::val<ChildBufferIndex> BorrowedNautilusBuffer::storeChild(BorrowedNautilusBuffer&& child)
{
    return nautilus::val<ChildBufferIndex>{nautilus::invoke<nautilus::no_throw>(
        +[](TupleBuffer* self, TupleBuffer* child) { return self->storeChildBuffer(*child).getRawValue(); }, buffer, child.asArg())};
}

nautilus::val<NES::TupleBuffer*> BorrowedNautilusBuffer::asArg()
{
    return buffer;
}

nautilus::val<const int8_t*> NautilusBuffer::data() const
{
    return std::visit(Overloaded{[](const auto& underlying) { return underlying.data(); }}, underlying);
}

nautilus::val<int8_t*> NautilusBuffer::data()
{
    return std::visit(Overloaded{[](auto& underlying) { return underlying.data(); }}, underlying);
}

/// NOLINTNEXTLINE(cppcoreguidelines-rvalue-reference-param-not-moved): the moved-from state is transferred via buffer.underlying below.
nautilus::val<ChildBufferIndex> NautilusBuffer::storeChild(NautilusBuffer&& buffer)
{
    return std::visit(
        Overloaded{
            [](auto& underlying, auto&& other) -> nautilus::val<ChildBufferIndex>
            { return underlying.storeChild(std::forward<decltype(other)>(other)); }},
        underlying,
        std::move(buffer.underlying));
}

OwnedNautilusBuffer NautilusBuffer::getChild(const nautilus::val<ChildBufferIndex>& index) const
{
    return std::visit(Overloaded{[&](const auto& underlying) -> OwnedNautilusBuffer { return underlying.getChild(index); }}, underlying);
}

nautilus::val<const NES::TupleBuffer*> BorrowedNautilusBuffer::asArg() const
{
    return buffer;
}

NautilusBuffer::NautilusBuffer(OwnedNautilusBuffer buffer) : underlying(std::move(buffer))
{
}

NautilusBuffer::NautilusBuffer(BorrowedNautilusBuffer buffer) : underlying(std::move(buffer))
{
}

nautilus::val<size_t> NautilusBuffer::getNumberOfRecords() const
{
    return std::visit(Overloaded{[](const auto& underlying) { return underlying.getNumberOfRecords(); }}, underlying);
}

nautilus::val<const TupleBuffer*> NautilusBuffer::asArg() const&
{
    return std::visit(Overloaded{[](const auto& underlying) { return underlying.asArg(); }}, underlying);
}

nautilus::val<TupleBuffer*> NautilusBuffer::asArg() &
{
    return std::visit(Overloaded{[](auto& underlying) { return underlying.asArg(); }}, underlying);
}

bool NautilusBuffer::isOwned() const
{
    return std::holds_alternative<OwnedNautilusBuffer>(underlying);
}

OwnedNautilusBuffer OwnedNautilusBuffer::copy(const NautilusBuffer& source)
{
    OwnedNautilusBuffer owned;
    /// Copy-assigning the TupleBuffer takes a reference-counted copy of the source's underlying buffer, so the new owned buffer keeps
    /// it alive on its own. source.asArg() works uniformly for an owned or a borrowed source.
    nautilus::invoke<nautilus::no_throw>(+[](TupleBuffer* self, const TupleBuffer* src) { *self = *src; }, owned.asArg(), source.asArg());
    return owned;
}
}
