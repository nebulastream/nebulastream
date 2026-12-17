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

#include <Interface/HashMap/ChainedHashMap/EntryRecordsRef.hpp>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <optional>
#include <utility>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/UnboundSchema.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMap.hpp>
#include <Interface/HashMap/ChainedHashMap/ChainedHashMapConfig.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <ErrorHandling.hpp>
#include <function.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_concepts.hpp>
#include <val_ptr.hpp>

namespace NES
{

namespace
{
/// The start of the value area if there are inline records
struct SmallBufferHeader
{
    uint32_t overflowChildIndex;
    /// At most the number of inline records of the map. The overflow paged vector counts the records after them.
    uint32_t numberOfInlineRecords;
};

SmallBufferHeader loadHeader(const int8_t* valueMemArea)
{
    SmallBufferHeader header{};
    std::memcpy(&header, valueMemArea, sizeof(header));
    return header;
}

void storeHeader(int8_t* valueMemArea, const SmallBufferHeader& header)
{
    std::memcpy(valueMemArea, &header, sizeof(header));
}

int8_t* getInlineRecordAddress(int8_t* valueMemArea, const uint64_t position, const uint64_t tupleSize)
{
    return valueMemArea + sizeof(SmallBufferHeader) + (position * tupleSize); /// NOLINT(cppcoreguidelines-pro-bounds-pointer-arithmetic)
}

/// Returns the child index of the new paged vector in the hash map buffer.
uint32_t
createPagedVector(TupleBuffer* hashMapBuffer, AbstractBufferProvider* bufferProvider, const uint64_t tupleSize, const uint64_t pageSize)
{
    auto pagedVectorBuffer = PagedVector::allocate(*bufferProvider, {.pageSize = pageSize, .tupleSize = tupleSize});
    return hashMapBuffer->storeChildBuffer(pagedVectorBuffer).getRawValue();
}

void initializeProxy(
    TupleBuffer* hashMapBuffer,
    int8_t* valueMemArea,
    AbstractBufferProvider* bufferProvider,
    const uint64_t inlineRecords,
    const uint64_t tupleSize,
    const uint64_t pageSize)
{
    if (inlineRecords == 0)
    {
        const auto childIndex = createPagedVector(hashMapBuffer, bufferProvider, tupleSize, pageSize);
        std::memcpy(valueMemArea, &childIndex, sizeof(childIndex));
        return;
    }
    storeHeader(valueMemArea, {.overflowChildIndex = EntryRecordsRef::NO_OVERFLOW, .numberOfInlineRecords = 0});
}

/// Counts a new record and returns its address, in the small buffer or in the paged vector for the records after the small buffer.
/// A record is counted only after the memory for it exists, as creating the paged vector or a page of it can throw.
int8_t* reserveRecordSlotProxy(
    TupleBuffer* hashMapBuffer,
    int8_t* valueMemArea,
    AbstractBufferProvider* bufferProvider,
    const uint64_t inlineRecords,
    const uint64_t tupleSize,
    const uint64_t pageSize)
{
    auto header = loadHeader(valueMemArea);
    if (header.numberOfInlineRecords < inlineRecords)
    {
        auto* const address = getInlineRecordAddress(valueMemArea, header.numberOfInlineRecords, tupleSize);
        header.numberOfInlineRecords += 1;
        storeHeader(valueMemArea, header);
        return address;
    }
    if (header.overflowChildIndex == EntryRecordsRef::NO_OVERFLOW)
    {
        header.overflowChildIndex = createPagedVector(hashMapBuffer, bufferProvider, tupleSize, pageSize);
        storeHeader(valueMemArea, header);
    }
    auto pagedVectorBuffer = hashMapBuffer->loadChildBuffer(ChildBufferIndex{header.overflowChildIndex});
    return PagedVector::load(pagedVectorBuffer).reserveRecordSlot(bufferProvider);
}

/// The record at `position` of the entry and the records behind it on the same page of the overflow paged vector
PagedVector::RecordSpan
locateOverflowRecords(const TupleBuffer* hashMapBuffer, const int8_t* valueMemArea, const uint64_t position, const uint64_t inlineRecords)
{
    PRECONDITION(position >= inlineRecords, "Inline records are not stored in the overflow paged vector");
    const auto header = loadHeader(valueMemArea);
    INVARIANT(header.overflowChildIndex != EntryRecordsRef::NO_OVERFLOW, "The entry has no overflow paged vector");
    const auto pagedVectorBuffer = hashMapBuffer->loadChildBuffer(ChildBufferIndex{header.overflowChildIndex});
    return PagedVector::load(pagedVectorBuffer).locateRecords(position - inlineRecords);
}

int8_t* firstOverflowRecordProxy(
    const TupleBuffer* hashMapBuffer, const int8_t* valueMemArea, const uint64_t position, const uint64_t inlineRecords)
{
    return locateOverflowRecords(hashMapBuffer, valueMemArea, position, inlineRecords).firstRecord;
}

uint64_t numberOfOverflowRecordsOnPageProxy(
    const TupleBuffer* hashMapBuffer, const int8_t* valueMemArea, const uint64_t position, const uint64_t inlineRecords)
{
    return locateOverflowRecords(hashMapBuffer, valueMemArea, position, inlineRecords).numberOfRecords;
}

uint64_t numberOfRecordsProxy(const TupleBuffer* hashMapBuffer, const int8_t* valueMemArea)
{
    const auto header = loadHeader(valueMemArea);
    if (header.overflowChildIndex == EntryRecordsRef::NO_OVERFLOW)
    {
        return header.numberOfInlineRecords;
    }
    const auto pagedVectorBuffer = hashMapBuffer->loadChildBuffer(ChildBufferIndex{header.overflowChildIndex});
    return header.numberOfInlineRecords + PagedVector::load(pagedVectorBuffer).getTotalNumberOfRecords();
}

/// Inline records have no var sized data (see getEffectiveInlineRecords), so nothing is loaded or allocated for them.
std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>> noVarSizedData(const nautilus::val<int8_t*>& /*fieldSlot*/)
{
    nautilus::invoke(+[] { throw UnknownException("Records in the small buffer of a hash map entry cannot have var sized data"); });
    return {nautilus::val<int8_t*>(nullptr), nautilus::val<uint64_t>(0)};
}

/// TODO #572: decide by a property of the data type whether a field stores its data outside the record,
/// so that new var sized types work without a change here.
bool hasVarSizedData(const Schema<QualifiedUnboundField, Ordered>& schema)
{
    return std::ranges::any_of(schema, [](const auto& field) { return field.getDataType().isType(DataType::Type::VARSIZED); });
}

/// Checks at trace time that the map's entries were sized for these records (see getEffectiveInlineRecords and getValueAreaSize).
/// The parameters are unused in builds without PRECONDITION checks.
void checkConfig([[maybe_unused]] const PagedVectorTupleLayout& tupleLayout, [[maybe_unused]] const ChainedHashMapConfig& config)
{
    [[maybe_unused]] const auto tupleSize = getSizeInBytes(tupleLayout.getSchema());
    PRECONDITION(
        config.inlineRecords == 0 or not hasVarSizedData(tupleLayout.getSchema()),
        "Records with var sized data cannot be stored in a hash map entry");
    PRECONDITION(
        config.entrySize >= sizeof(ChainedHashMapEntry) + EntryRecordsRef::getValueAreaSize(config.inlineRecords, tupleSize),
        "An entry of {} bytes cannot hold {} records of {} bytes",
        config.entrySize,
        config.inlineRecords,
        tupleSize);
}

nautilus::val<int8_t*> noVarSizedAllocation(const nautilus::val<int8_t*>& /*fieldSlot*/, const nautilus::val<uint64_t>& /*size*/)
{
    nautilus::invoke(+[] { throw UnknownException("Records in the small buffer of a hash map entry cannot have var sized data"); });
    return {nullptr};
}
}

uint64_t EntryRecordsRef::getEffectiveInlineRecords(
    const Schema<QualifiedUnboundField, Ordered>& schema, const uint64_t requestedInlineRecords, const uint64_t pageSize)
{
    const auto tupleSize = getSizeInBytes(schema);
    PRECONDITION(tupleSize > 0, "The records of a hash join entry need at least one byte");
    if (requestedInlineRecords == 0 or hasVarSizedData(schema))
    {
        return 0;
    }
    /// An entry (and thereby the small buffer) should only take a small part of the page of the hash map that stores it.
    const uint64_t maximumValueAreaSize = pageSize / 8;
    if (maximumValueAreaSize <= sizeof(SmallBufferHeader))
    {
        return 0;
    }
    return std::min<uint64_t>(requestedInlineRecords, (maximumValueAreaSize - sizeof(SmallBufferHeader)) / tupleSize);
}

uint64_t EntryRecordsRef::getValueAreaSize(const uint64_t inlineRecords, const uint64_t tupleSize)
{
    if (inlineRecords == 0)
    {
        return sizeof(uint32_t);
    }
    return sizeof(SmallBufferHeader) + (inlineRecords * tupleSize);
}

void EntryRecordsRef::initialize(
    const BorrowedNautilusBuffer& hashMapBuffer,
    const nautilus::val<int8_t*>& valueMemArea,
    const std::shared_ptr<PagedVectorTupleLayout>& tupleLayout,
    const ChainedHashMapConfig& config,
    const nautilus::val<AbstractBufferProvider*>& bufferProvider)
{
    checkConfig(*tupleLayout, config);
    auto buffer = hashMapBuffer;
    nautilus::invoke(
        initializeProxy,
        buffer.asArg(),
        valueMemArea,
        bufferProvider,
        nautilus::val<uint64_t>(config.inlineRecords),
        nautilus::val<uint64_t>(getSizeInBytes(tupleLayout->getSchema())),
        nautilus::val<uint64_t>(config.pageSize));
}

EntryRecordsRef::EntryRecordsRef(
    const BorrowedNautilusBuffer& hashMapBuffer,
    const nautilus::val<int8_t*>& valueMemArea,
    std::shared_ptr<PagedVectorTupleLayout> tupleLayout,
    const ChainedHashMapConfig& config)
    : hashMapBuffer(hashMapBuffer)
    , valueMemArea(valueMemArea)
    , tupleLayout(std::move(tupleLayout))
    , inlineRecords(config.inlineRecords)
    , pageSize(config.pageSize)
    , tupleSize(getSizeInBytes(this->tupleLayout->getSchema()))
{
    checkConfig(*this->tupleLayout, config);
    if (inlineRecords == 0)
    {
        auto pagedVectorBuffer = this->hashMapBuffer.getChildFromIndexAddress(static_cast<nautilus::val<uint32_t*>>(valueMemArea));
        pagedVector.emplace(std::move(pagedVectorBuffer), this->tupleLayout);
    }
}

void EntryRecordsRef::pushBack(const Record& record, const nautilus::val<AbstractBufferProvider*>& bufferProvider)
{
    if (inlineRecords == 0)
    {
        pagedVector->pushBack(record, bufferProvider);
        return;
    }
    const auto address = nautilus::invoke(
        reserveRecordSlotProxy,
        hashMapBuffer.asArg(),
        valueMemArea,
        bufferProvider,
        nautilus::val<uint64_t>(inlineRecords),
        nautilus::val<uint64_t>(tupleSize),
        nautilus::val<uint64_t>(pageSize));
    tupleLayout->writeRecord(record, address, noVarSizedAllocation);
}

EntryRecordsRef::Iterator EntryRecordsRef::begin() const
{
    if (inlineRecords == 0)
    {
        return Iterator{hashMapBuffer, valueMemArea, tupleLayout, inlineRecords, tupleSize, pagedVector->begin()};
    }
    return Iterator{hashMapBuffer, valueMemArea, tupleLayout, inlineRecords, tupleSize, std::nullopt};
}

EntryRecordsRef::Sentinel EntryRecordsRef::end() const
{
    if (inlineRecords == 0)
    {
        return Sentinel{pagedVector->end()};
    }
    return Sentinel{nautilus::invoke(numberOfRecordsProxy, hashMapBuffer.asArg(), valueMemArea)};
}

EntryRecordsRef::Iterator::Iterator(
    BorrowedNautilusBuffer hashMapBuffer,
    nautilus::val<int8_t*> valueMemArea,
    std::shared_ptr<PagedVectorTupleLayout> tupleLayout,
    const uint64_t inlineRecords,
    const uint64_t tupleSize,
    std::optional<PagedVectorRefIter> pagedVectorIterator)
    : hashMapBuffer(std::move(hashMapBuffer))
    , valueMemArea(std::move(valueMemArea))
    , tupleLayout(std::move(tupleLayout))
    , inlineRecords(inlineRecords)
    , tupleSize(tupleSize)
    , firstRecordOfSpan(this->valueMemArea + nautilus::val<uint64_t>(sizeof(SmallBufferHeader)))
    , spanEnd(inlineRecords)
    , pagedVectorIterator(std::move(pagedVectorIterator))
{
}

Record EntryRecordsRef::Iterator::operator*() const
{
    if (pagedVectorIterator)
    {
        return **pagedVectorIterator;
    }
    if (position >= spanEnd)
    {
        const auto inlineRecordCount = nautilus::val<uint64_t>(inlineRecords);
        firstRecordOfSpan = nautilus::invoke(firstOverflowRecordProxy, hashMapBuffer.asArg(), valueMemArea, position, inlineRecordCount);
        spanStart = position;
        spanEnd = position
            + nautilus::invoke(numberOfOverflowRecordsOnPageProxy, hashMapBuffer.asArg(), valueMemArea, position, inlineRecordCount);
    }
    const auto address = firstRecordOfSpan + ((position - spanStart) * nautilus::val<uint64_t>(tupleSize));
    return tupleLayout->readRecord(address, noVarSizedData);
}

EntryRecordsRef::Iterator& EntryRecordsRef::Iterator::operator++()
{
    if (pagedVectorIterator)
    {
        ++*pagedVectorIterator;
    }
    else
    {
        position = position + 1;
    }
    return *this;
}

nautilus::val<bool> EntryRecordsRef::Iterator::operator!=(const Sentinel& end) const
{
    if (pagedVectorIterator)
    {
        return *pagedVectorIterator != *end.pagedVectorSentinel;
    }
    return position != end.numberOfRecords;
}

}
