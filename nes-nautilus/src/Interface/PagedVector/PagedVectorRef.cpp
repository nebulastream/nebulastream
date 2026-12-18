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
#include <Interface/PagedVector/PagedVectorRef.hpp>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <iterator>
#include <memory>
#include <utility>
#include <vector>

#include <cstdint>
#include <ranges>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/RecordLayoutUtil.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Interface/VarsizedResolver.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <nautilus/function.hpp>
#include <nautilus/val.hpp>
#include <ErrorHandling.hpp>
#include <static.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>
#include <val_ptr.hpp>
#include <common/FunctionAttributes.hpp>

namespace NES
{
namespace
{
uint64_t getTotalNumberOfRecordsProxy(const TupleBuffer* pagedVectorBuffer)
{
    const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
    return pagedVector.getTotalNumberOfRecords();
}

/// Resolves the page containing `entryPos`, loads its TupleBuffer into `outPageBuffer`, and returns the in-page index.
uint64_t loadPageForEntryProxy(const TupleBuffer* pagedVectorBuffer, const uint64_t entryPos, TupleBuffer* outPageBuffer)
{
    const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
    PRECONDITION(pagedVector.getStatus() == PagedVector::VALID_PV, "Paged Vector must be valid for access.");
    const auto inlineCapacity = pagedVector.getInlineCapacity();
    if (entryPos < inlineCapacity)
    {
        /// The page is the main buffer itself for the records that are stored inline.
        *outPageBuffer = *pagedVectorBuffer;
        return entryPos;
    }
    const auto pageIdx = pagedVector.getPageIndex(entryPos);
    *outPageBuffer = pagedVectorBuffer->loadChildBuffer(pagedVector.getPageChildIndex(pageIdx));
    const uint64_t prevCumulativeSum = pageIdx > 0 ? pagedVector.getCumulativeSum(pageIdx - 1) : 0;
    return (entryPos - inlineCapacity) - prevCumulativeSum;
}

/// Factory method that returns the lambda function to read a record from a given page. The pageBuffer argument is the capture variable of the page to read from.
/// When the labda is invoked, its argument should be the memory address pointing at the beginning of a record in that page.
/// It captures a pointer, not the buffer: a captured buffer is a TupleBuffer copy, which costs a retain and a release in the generated
/// code for every record read. The caller keeps the page alive while the record is read.
auto makeVarSizedLoadFunction(const nautilus::val<const TupleBuffer*>& pageBuffer)
{
    /// NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks,bugprone-exception-escape)
    return [pageBuffer](const nautilus::val<int8_t*>& fieldSlot) -> std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>>
    {
        auto variableSizedAccess = static_cast<nautilus::val<VariableSizedAccess*>>(fieldSlot);
        auto varSizedPtr = invoke(
            {.modRefInfo = nautilus::ModRefInfo::Ref, .willReturn = true, .noUnwind = true},
            +[](const TupleBuffer* pageBuffer, const VariableSizedAccess* access) -> int8_t*
            {
                INVARIANT(pageBuffer != nullptr, "Page buffer MUST NOT be null");
                INVARIANT(access != nullptr, "VariableSizedAccess MUST NOT be null");
                /// The page holds the child buffer, so the pointer stays valid while the page is alive, without taking a reference.
                return pageBuffer->withChildBuffer(
                    access->getIndex(),
                    [access](const TupleBufferView varSizedPage)
                    {
                        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): TupleBuffer hands out int8_t spans by design.
                        return reinterpret_cast<int8_t*>(
                            varSizedPage.getAvailableMemoryArea<>().subspan(access->getOffset().getRawOffset()).data());
                    });
            },
            pageBuffer,
            variableSizedAccess);
        auto varSizedDataLength = invoke(
            {.modRefInfo = nautilus::ModRefInfo::Ref, .willReturn = true, .noUnwind = true},
            +[](const VariableSizedAccess* access) -> uint64_t
            {
                INVARIANT(access != nullptr, "VariableSizedAccess MUST NOT be null");
                return access->getSize().getRawSize();
            },
            variableSizedAccess);
        return {varSizedPtr, varSizedDataLength}; /// NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks)
    };
}

/// Returns the address of a variable-sized value of the record at `entryPos`.
/// Loads the page of the variable-sized value first..
int8_t* loadVarSizedOfEntryProxy(const TupleBuffer* pagedVectorBuffer, const uint64_t entryPos, const VariableSizedAccess* access)
{
    INVARIANT(pagedVectorBuffer != nullptr, "Paged vector buffer MUST NOT be null");
    INVARIANT(access != nullptr, "VariableSizedAccess MUST NOT be null");
    const auto toAddress = [access](const TupleBufferView varSizedBuffer)
    {
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): TupleBuffer hands out int8_t spans by design.
        return reinterpret_cast<int8_t*>(varSizedBuffer.getAvailableMemoryArea<>().subspan(access->getOffset().getRawOffset()).data());
    };
    const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
    if (entryPos < pagedVector.getInlineCapacity())
    {
        return pagedVectorBuffer->withChildBuffer(access->getIndex(), toAddress);
    }
    return pagedVectorBuffer->withChildBuffer(
        pagedVector.getPageChildIndex(pagedVector.getPageIndex(entryPos)),
        [&](const TupleBufferView page) { return page.withChildBuffer(access->getIndex(), toAddress); });
}

/// Returns a LoadVarSizedFunction that loads the page of the varsized function on demand.
/// Compared to makeVarSizedLoadFunction, it does not depend on any materialized pages to be kept alive.
/// Use it for STRUCT values.
auto makeEntryVarSizedLoadFunction(const nautilus::val<const TupleBuffer*>& pagedVectorBuffer, const nautilus::val<uint64_t>& entryPos)
{
    /// NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks,bugprone-exception-escape)
    return
        [pagedVectorBuffer, entryPos](const nautilus::val<int8_t*>& fieldSlot) -> std::pair<nautilus::val<int8_t*>, nautilus::val<uint64_t>>
    {
        auto variableSizedAccess = static_cast<nautilus::val<VariableSizedAccess*>>(fieldSlot);
        auto varSizedPtr = invoke(
            {.modRefInfo = nautilus::ModRefInfo::Ref, .willReturn = true, .noUnwind = true},
            loadVarSizedOfEntryProxy,
            pagedVectorBuffer,
            entryPos,
            variableSizedAccess);
        auto varSizedDataLength = invoke(
            {.modRefInfo = nautilus::ModRefInfo::Ref, .willReturn = true, .noUnwind = true},
            +[](const VariableSizedAccess* access) -> uint64_t
            {
                INVARIANT(access != nullptr, "VariableSizedAccess MUST NOT be null");
                return access->getSize().getRawSize();
            },
            variableSizedAccess);
        return {varSizedPtr, varSizedDataLength}; /// NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks)
    };
}

/// Factory method that returns the lambda function to write a record at a specific memory address in a paged vector page.
/// The lastPageBuffer argument is the capture variable pointing to the last page of the paged vector.
/// When the lambda is invoked, its arguments should be the memory pointing to the start where the record will be written to and the record's size.
auto makeVarSizedAllocFunction(const NautilusBuffer& lastPageBuffer, const nautilus::val<AbstractBufferProvider*>& bufferProvider)
{
    /// The lambda captures a non-const copy of the page buffer, as it stores new var-sized buffers as its children.
    return /// NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks)
        /// NOLINTNEXTLINE(bugprone-exception-escape): nautilus::invoke ignores the lambda's exception spec; INVARIANT may throw on bad input.
        [lastPageBuffer = NautilusBuffer{lastPageBuffer}, bufferProvider](
            const nautilus::val<int8_t*>& fieldSlot, const nautilus::val<uint64_t>& allocationSize) mutable -> nautilus::val<int8_t*>
    {
        return invoke( /// NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks)
            +[](TupleBuffer* pageBuffer, AbstractBufferProvider* bufferProvider, int8_t* fieldSlot, uint64_t allocationSize) -> int8_t*
            {
                INVARIANT(pageBuffer != nullptr, "Page buffer must not be null");
                INVARIANT(bufferProvider != nullptr, "BufferProvider must not be null");

                auto numChildren = pageBuffer->getNumberOfChildBuffers();
                if (numChildren > 0)
                {
                    auto lastVarSizedBufferIndex = ChildBufferIndex{static_cast<uint32_t>(numChildren - 1)};
                    TupleBuffer lastVarSizedBuffer = pageBuffer->loadChildBuffer(lastVarSizedBufferIndex);
                    const uint64_t lastVarSizedBufferSize = lastVarSizedBuffer.getBufferSize();
                    const uint64_t lastVarSizedBufferNumTuples = lastVarSizedBuffer.getNumberOfTuples();
                    if (lastVarSizedBufferNumTuples + allocationSize <= lastVarSizedBufferSize)
                    {
                        lastVarSizedBuffer.setNumberOfTuples(allocationSize + lastVarSizedBufferNumTuples);
                        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): fieldSlot is the typed VariableSizedAccess slot.
                        *reinterpret_cast<VariableSizedAccess*>(fieldSlot) = VariableSizedAccess{
                            lastVarSizedBufferIndex,
                            VariableSizedAccess::Offset{lastVarSizedBufferNumTuples},
                            VariableSizedAccess::Size{allocationSize}};
                        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): TupleBuffer hands out int8_t spans by design.
                        return reinterpret_cast<int8_t*>(lastVarSizedBuffer
                                                             .getAvailableMemoryArea<>() /// NOLINT(clang-analyzer-cplusplus.NewDeleteLeaks)
                                                             .subspan(lastVarSizedBufferNumTuples)
                                                             .data());
                    }
                }
                TupleBuffer newVarSizedBuffer;
                if (allocationSize <= bufferProvider->getBufferSize())
                {
                    newVarSizedBuffer = bufferProvider->getBufferBlocking();
                }
                else
                {
                    /// The pooled buffer size can't hold this value; fall back to an unpooled buffer sized to fit it exactly.
                    auto unpooledBuffer = bufferProvider->getUnpooledBuffer(allocationSize);
                    if (not unpooledBuffer.has_value())
                    {
                        throw BufferAllocationFailure("No unpooled TupleBuffer available for oversized varsized value.");
                    }
                    newVarSizedBuffer = std::move(unpooledBuffer.value());
                }
                auto childIndex = pageBuffer->storeChildBuffer(newVarSizedBuffer);
                newVarSizedBuffer = pageBuffer->loadChildBuffer(childIndex);
                /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast): fieldSlot is the typed VariableSizedAccess slot.
                *reinterpret_cast<VariableSizedAccess*>(fieldSlot)
                    = VariableSizedAccess{childIndex, VariableSizedAccess::Offset{0}, VariableSizedAccess::Size{allocationSize}};
                newVarSizedBuffer.setNumberOfTuples(allocationSize);
                /// NOLINTNEXTLINE(clang-analyzer-cplusplus.NewDeleteLeaks,cppcoreguidelines-pro-type-reinterpret-cast)
                return reinterpret_cast<int8_t*>(newVarSizedBuffer.getAvailableMemoryArea<>().data());
            },
            lastPageBuffer.asArg(),
            bufferProvider,
            fieldSlot,
            allocationSize);
    };
}
}

nautilus::val<uint64_t> PagedVectorRef::getNumberOfRecords() const
{
    return nautilus::invoke(getTotalNumberOfRecordsProxy, pagedVectorBuffer.asArg());
}

PagedVectorRef::PagedVectorRef(NautilusBuffer pagedVectorBuffer, std::shared_ptr<PagedVectorTupleLayout> tupleLayout)
    : pagedVectorBuffer(std::move(pagedVectorBuffer)), tupleLayout(std::move(tupleLayout))
{
}

Record DefaultPagedVectorTupleLayout::readRecord(const nautilus::val<int8_t*> recordMemAddress, LoadVarSizedFunction loadFunction) const
{
    uint64_t fieldOffset = 0;
    const auto access = FieldAccess::createFieldAccesses(
        schema,
        [&fieldOffset, &recordMemAddress](const auto& field)
        {
            const auto dataType = field.getDataType();
            FieldAccess fieldAccess{
                .name = field.getFullyQualifiedName(),
                .dataType = dataType,
                .address = recordMemAddress + nautilus::val<uint64_t>(fieldOffset)};
            fieldOffset += dataType.getSizeInBytesWithNull();
            return fieldAccess;
        });
    return readRecordFields(access, loadFunction);
}

void DefaultPagedVectorTupleLayout::writeRecord(
    const Record& record, nautilus::val<std::int8_t*> memoryForRecord, AllocateVarSizedFunction allocateVarSized)
{
    /// Varsized data is appended to the paged vector's page via the allocate callback, then copied in.
    const VarSizedStoreFn storeVarSized =
        [&allocateVarSized](
            const nautilus::val<int8_t*>& slot, const nautilus::val<int8_t*>& varsizedContent, const nautilus::val<uint64_t>& varsizedSize)
    {
        const nautilus::val<int8_t*> varSizedMemAddress = allocateVarSized(slot, varsizedSize);
        invoke(
            +[](int8_t* varSizedMemAddress, const int8_t* varSizedDataPtr, const uint64_t varSizedDataLength)
            {
                INVARIANT(varSizedMemAddress != nullptr, "Memory address MUST NOT be null at this point");
                std::memcpy(varSizedMemAddress, varSizedDataPtr, varSizedDataLength);
            },
            varSizedMemAddress,
            varsizedContent,
            varsizedSize);
    };
    uint64_t fieldOffset = 0;
    const auto access = FieldAccess::createFieldAccesses(
        schema,
        [&fieldOffset, &memoryForRecord](const auto& field)
        {
            const auto dataType = field.getDataType();
            FieldAccess fieldAccess{
                .name = field.getFullyQualifiedName(),
                .dataType = dataType,
                .address = memoryForRecord + nautilus::val<uint64_t>(fieldOffset)};
            fieldOffset += dataType.getSizeInBytesWithNull();
            return fieldAccess;
        });
    writeRecordFields(access, record, storeVarSized);
}

void PagedVectorRef::pushBack(const Record& record, const nautilus::val<AbstractBufferProvider*>& bufferProvider)
{
    /// get the page of the paged vector to write to. Append new page if necessary
    OwnedNautilusBuffer lastPageBuffer;
    invoke(
        +[](TupleBuffer* pagedVectorBuffer, AbstractBufferProvider* bufferProvider, TupleBuffer* currentPage)
        {
            PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
            PRECONDITION(pagedVector.getStatus() == PagedVector::VALID_PV, "Paged Vector must be valid for push_back.");
            pagedVector.appendPageIfFull(bufferProvider);
            if (pagedVector.getTotalNumberOfRecords() < pagedVector.getInlineCapacity())
            {
                /// The record is stored in the main buffer
                *currentPage = *pagedVectorBuffer;
                return;
            }
            auto numPages = pagedVector.getNumberOfPages();
            *currentPage = pagedVectorBuffer->loadChildBuffer(pagedVector.getPageChildIndex(numPages - 1));
        },
        pagedVectorBuffer.asArg(),
        bufferProvider,
        lastPageBuffer.asArg());

    /// get the address in the page bufer to write the record to
    auto recordAddress = nautilus::invoke(
        +[](TupleBuffer* pagedVectorBuffer, TupleBuffer* lastPageBuffer) -> int8_t*
        {
            const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
            const auto totalTuplesNum = pagedVector.getTotalNumberOfRecords();
            const auto inlineCapacity = pagedVector.getInlineCapacity();
            /// compute index WITHIN the last page, or within the main buffer for the inline records
            const uint64_t indexWithinPage
                = totalTuplesNum < inlineCapacity ? totalTuplesNum : (totalTuplesNum - inlineCapacity) % pagedVector.getPageCapacity();
            return pagedVector.getRecordAddress(*lastPageBuffer, indexWithinPage);
        },
        pagedVectorBuffer.asArg(),
        lastPageBuffer.asArg());
    /// write the record using the lambda method from the factory
    tupleLayout->writeRecord(record, recordAddress, makeVarSizedAllocFunction(lastPageBuffer, bufferProvider));
    /// increase the entry count in the page
    nautilus::invoke(
        +[](TupleBuffer* pagedVectorBuffer, TupleBuffer* lastPageBuffer)
        {
            lastPageBuffer->setNumberOfTuples(lastPageBuffer->getNumberOfTuples() + 1);
            PagedVector::load(*pagedVectorBuffer).incrementNumberOfRecords();
        },
        pagedVectorBuffer.asArg(),
        lastPageBuffer.asArg());
}

Record PagedVectorRef::at(const nautilus::val<uint64_t>& entryPos) const
{
    /// Resolve the page and materialize the page buffer (needed for varsized child loads); return the in-page index.
    OwnedNautilusBuffer pageBuffer;
    auto entryBufferPos = invoke(loadPageForEntryProxy, pagedVectorBuffer.asArg(), entryPos, pageBuffer.asArg());

    auto recordAddress = invoke(
        +[](const TupleBuffer* pagedVectorBuffer, TupleBuffer* pageBuffer, const uint64_t entryBufferPos) -> int8_t*
        {
            const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
            return pagedVector.getRecordAddress(*pageBuffer, entryBufferPos);
        },
        pagedVectorBuffer.asArg(),
        pageBuffer.asArg(),
        entryBufferPos);

    const bool hasStructFields = std::ranges::any_of(
        tupleLayout->getSchema(), [](const auto& field) { return field.getDataType().type == DataType::Type::STRUCT; });
    if (hasStructFields)
    {
        /// Since STRUCT values load contained VARSIZED values on-demand via the LoadVarSizedFunction, the LoadVarSizedFunction obtains the main buffer and the entryPos,
        /// so the buffer of the record can be loaded again when StructData accesses a varsized value in it.
        return tupleLayout->readRecord(recordAddress, makeEntryVarSizedLoadFunction(std::as_const(pagedVectorBuffer).asArg(), entryPos));
    }
    /// Without STRUCT fields, all VARSIZED values are loaded while reading the record, i.e., while the page buffer is still alive.
    /// Thus, we can use the faster LoadVarSizedFunction that captures page buffer.
    return tupleLayout->readRecord(recordAddress, makeVarSizedLoadFunction(std::as_const(pageBuffer).asArg()));
}

PagedVectorRefIter PagedVectorRef::begin() const
{
    if (getNumberOfRecords() == 0)
    {
        return PagedVectorRefIter(*this, tupleLayout, OwnedNautilusBuffer{}, 0, 0);
    }

    /// The first page is the main buffer if the paged vector has an inline page.
    OwnedNautilusBuffer firstPage;
    invoke(loadPageForEntryProxy, pagedVectorBuffer.asArg(), nautilus::val<uint64_t>(0), firstPage.asArg());
    return PagedVectorRefIter(*this, tupleLayout, std::move(firstPage), 0, 0);
}

PagedVectorRefIterSentinel PagedVectorRef::end() const
{
    const auto numberOfTuplesInPagedVector = nautilus::invoke(getTotalNumberOfRecordsProxy, pagedVectorBuffer.asArg());
    return PagedVectorRefIterSentinel(numberOfTuplesInPagedVector);
}

PagedVectorRefIter::PagedVectorRefIter(
    PagedVectorRef pagedVector,
    const std::shared_ptr<PagedVectorTupleLayout>& tupleLayout,
    OwnedNautilusBuffer curPage,
    const nautilus::val<uint64_t>& posOnPage,
    const nautilus::val<uint64_t>& pos)
    : pagedVector(std::move(pagedVector)), pos(pos), posOnPage(posOnPage), curPage(std::move(curPage)), tupleLayout(tupleLayout)
{
}

Record PagedVectorRefIter::operator*() const
{
    auto numberOfRecordsOnPage = curPage.getNumberOfRecords();
    if (posOnPage >= numberOfRecordsOnPage)
    {
        posOnPage = nautilus::invoke(loadPageForEntryProxy, pagedVector.pagedVectorBuffer.asArg(), pos, curPage.asArg());
    }
    /// get the record's address in the page bufer
    auto recordAddress = invoke(
        +[](const TupleBuffer* pagedVectorBuffer, TupleBuffer* pageBuffer, uint64_t entryBufferPos) -> int8_t*
        {
            const PagedVector pagedVector = PagedVector::load(*pagedVectorBuffer);
            return pagedVector.getRecordAddress(*pageBuffer, entryBufferPos);
        },
        pagedVector.pagedVectorBuffer.asArg(),
        curPage.asArg(),
        posOnPage);
    /// Read the record from the address using the lambda method from the factory
    return tupleLayout->readRecord(recordAddress, makeVarSizedLoadFunction(std::as_const(curPage).asArg()));
}

PagedVectorRefIter& PagedVectorRefIter::operator++()
{
    pos = pos + 1;
    posOnPage = posOnPage + 1;
    return *this;
}

PagedVectorRefIter PagedVectorRefIter::operator++(int)
{
    auto tmp = *this;
    ++*this;
    return tmp;
}

nautilus::val<bool> PagedVectorRefIter::operator==(const PagedVectorRefIterSentinel& other) const
{
    return this->pos == other.numberOfTuplesInPagedVector;
}

nautilus::val<bool> PagedVectorRefIter::operator!=(const PagedVectorRefIterSentinel& other) const
{
    return not(*this == other);
}

nautilus::val<uint64_t> PagedVectorRefIter::operator-(const PagedVectorRefIter& other) const
{
    return pos - other.pos;
}

PagedVectorRefIterSentinel::PagedVectorRefIterSentinel(const nautilus::val<uint64_t>& numTuplesInPagedVector)
    : numberOfTuplesInPagedVector(numTuplesInPagedVector)
{
}

nautilus::val<bool> PagedVectorRefIterSentinel::operator==(const PagedVectorRefIter& other) const
{
    return other == *this;
}

nautilus::val<bool> PagedVectorRefIterSentinel::operator!=(const PagedVectorRefIter& other) const
{
    return other != *this;
}

}
