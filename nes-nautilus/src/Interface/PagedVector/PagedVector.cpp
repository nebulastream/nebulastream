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
#include <Interface/PagedVector/PagedVector.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <tuple>
#include <utility>
#include <vector>

#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/MemoryUtils.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/Logger.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Buffer structure:
/// main buffer (header, inline records)
/// ├── child 0 .. k-1: var sized data of the inline records
/// ├── child k (firstPageChildIndex): page 0 (header, records)
/// │     └── children: var sized data of its records
/// └── child k+n-1: page n-1
///
/// Each page holds (page size - page header) / tuple size records.
/// The main buffer stores the first records behind its header (the inline records), which saves a page for vectors with few records.

void PagedVector::Page::init(TupleBuffer buffer)
{
    new (buffer.getAvailableMemoryArea<Header>().data()) Header(0);
}

PagedVector::Page PagedVector::Page::load(const TupleBufferView buffer)
{
    return Page(buffer);
}

size_t PagedVector::Page::getCumulativeSum() const
{
    return header().cumulativeSum;
}

void PagedVector::Page::setCumulativeSum(size_t newCumulativeSum)
{
    header().cumulativeSum = newCumulativeSum;
}

uint64_t PagedVector::Page::getNumberOfTuples() const
{
    return buffer.getNumberOfTuples();
}

TupleBuffer PagedVector::allocate(AbstractBufferProvider& bufferProvider, const PagedVectorConfig& config)
{
    auto buffer = bufferProvider.getBufferBlocking();
    PRECONDITION(
        buffer.getBufferSize() >= sizeof(Header),
        "The main buffer of {} bytes cannot hold the header of a paged vector",
        buffer.getBufferSize());
    auto* const header = new (buffer.getAvailableMemoryArea<Header>().data()) Header(0, config.pageSize, config.tupleSize);
    buffer.setNumberOfTuples(0);
    /// At most as many inline records as a page holds, so that copyPagesFrom and movePagesFrom can turn them into one page.
    header->inlineCapacity = std::min((buffer.getBufferSize() - sizeof(Header)) / config.tupleSize, header->pageCapacity);
    return buffer;
}

void PagedVector::updateCumulativeSumLastItem() const
{
    if (getNumberOfPages() == 0)
    {
        return;
    }
    const auto lastPageIndex = getNumberOfPages() - 1;
    const uint64_t penultimateCumulativeSum = lastPageIndex >= 1 ? getCumulativeSum(lastPageIndex - 1) : 0;
    withPage(lastPageIndex, [&](Page lastPage) { lastPage.setCumulativeSum(lastPage.getNumberOfTuples() + penultimateCumulativeSum); });
}

void PagedVector::updateCumulativeSumAllPages() const
{
    size_t curCumulativeSum = 0;
    const uint64_t totalPages = getNumberOfPages();
    for (uint64_t i = 0; i < totalPages; i++)
    {
        curCumulativeSum = withPage(
            i,
            [&](Page page)
            {
                page.setCumulativeSum(page.getNumberOfTuples() + curCumulativeSum);
                return page.getCumulativeSum();
            });
    }
}

/// A page with the inline records and, as its children, their var sized data.
/// The children keep their indices, so the records still find their var sized data.
/// The page shares the var sized data with the main buffer.
TupleBuffer PagedVector::inlineRecordsAsPage(AbstractBufferProvider& bufferProvider) const
{
    auto page = getBuffer(getPageBufferSize(), bufferProvider);
    Page::init(page);
    const auto numberOfInlineRecords = buffer->getNumberOfTuples();
    const auto records = buffer->getAvailableMemoryArea().subspan(sizeof(Header), numberOfInlineRecords * getTupleSize());
    std::ranges::copy(records, page.getAvailableMemoryArea().subspan(Page::getHeaderSize()).begin());
    page.setNumberOfTuples(numberOfInlineRecords);

    /// Without pages, all children of the main buffer belong to the inline records.
    const uint32_t numberOfVarSizedChildren = getNumberOfPages() > 0 ? header().firstPageChildIndex : buffer->getNumberOfChildBuffers();
    for (uint32_t childIndex = 0; childIndex < numberOfVarSizedChildren; ++childIndex)
    {
        auto child = buffer->loadChildBuffer(ChildBufferIndex{childIndex});
        const auto newIndex = page.storeChildBuffer(child);
        INVARIANT(
            newIndex.getRawValue() == childIndex, "The var sized data of an inline record moved from child {} to {}", childIndex, newIndex);
    }
    return page;
}

/// The main buffer takes no further records afterwards.
void PagedVector::appendPage(TupleBuffer& page)
{
    if (getNumberOfPages() == 0)
    {
        /// The children of the main buffer so far belong to the inline records.
        header().firstPageChildIndex = buffer->getNumberOfChildBuffers();
    }
    /// Positions below the inline capacity are read from the main buffer, so the records after the appended page must not go there.
    header().inlineCapacity = buffer->getNumberOfTuples();
    std::ignore = buffer->storeChildBuffer(page);
    header().numPages++;
}

void PagedVector::copyPagesFrom(AbstractBufferProvider& bufferProvider, const PagedVector& other)
{
    /// NOLINTNEXTLINE(readability-simplify-boolean-expr): clang-tidy sees the negated PRECONDITION expansion.
    PRECONDITION(
        header().status == VALID_PV and other.header().status == VALID_PV,
        "Both paged vectors have to be valid and properly initialized to copy pages.");
    PRECONDITION(
        getPageBufferSize() == other.getPageBufferSize() and getTupleSize() == other.getTupleSize(),
        "Pages can only be copied between paged vectors with the same page and tuple size.");
    if (other.buffer->getNumberOfTuples() > 0)
    {
        auto inlineRecords = deepCopyBuffer(other.inlineRecordsAsPage(bufferProvider), bufferProvider);
        appendPage(inlineRecords);
    }
    for (uint64_t pageIdx = 0; pageIdx < other.getNumberOfPages(); ++pageIdx)
    {
        auto destPage = deepCopyBuffer(other.buffer->loadChildBuffer(other.getPageChildIndex(pageIdx)), bufferProvider);
        appendPage(destPage);
    }
    header().numRecords += other.header().numRecords;
    header().acceptsRecords = false;
    updateCumulativeSumAllPages();
}

void PagedVector::movePagesFrom(AbstractBufferProvider& bufferProvider, PagedVector& other)
{
    /// NOLINTNEXTLINE(readability-simplify-boolean-expr): clang-tidy sees the negated PRECONDITION expansion.
    PRECONDITION(
        header().status == VALID_PV and other.header().status == VALID_PV,
        "Both paged vectors have to be valid and properly initialized to move pages.");
    PRECONDITION(
        getPageBufferSize() == other.getPageBufferSize() and getTupleSize() == other.getTupleSize(),
        "Pages can only be moved between paged vectors with the same page and tuple size.");
    /// The inline records of `other` are copied to a new page, which takes their var sized data along.
    if (other.buffer->getNumberOfTuples() > 0)
    {
        auto inlineRecords = other.inlineRecordsAsPage(bufferProvider);
        appendPage(inlineRecords);
    }
    for (uint64_t i = 0; i < other.getNumberOfPages(); ++i)
    {
        auto otherPageBuffer = other.buffer->loadChildBuffer(other.getPageChildIndex(i));
        appendPage(otherPageBuffer);
    }
    header().numRecords += other.header().numRecords;
    header().acceptsRecords = false;
    updateCumulativeSumAllPages();
    other.header().status = INVALID_PV;
}

void PagedVector::addNewPage(AbstractBufferProvider* bufferProvider, const uint64_t bufferSize)
{
    /// Either no pages exist, or the last page is full so allocate a new one
    auto page = getBuffer(bufferSize, *bufferProvider);
    updateCumulativeSumLastItem();
    Page::init(page);
    appendPage(page);
}

void PagedVector::appendPageIfFull(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "BufferProvider can not be null.");
    PRECONDITION(getStatus() == VALID_PV, "Paged Vector must be valid for appending new pages.");
    PRECONDITION(header().acceptsRecords, "Records cannot be appended after copyPagesFrom or movePagesFrom");
    if (getTotalNumberOfRecords() < getInlineCapacity())
    {
        /// The main buffer still has space
        return;
    }
    auto numPages = getNumberOfPages();
    if (numPages > 0)
    {
        if (withPage(numPages - 1, [](const Page lastPage) { return lastPage.getNumberOfTuples(); }) < getPageCapacity())
        {
            return;
        }
    }
    /// Either no pages exist, or the last page is full so allocate a new one.
    /// The page must be exactly as large as the page size from which the header computed the page capacity.
    addNewPage(bufferProvider, getPageBufferSize());
}

size_t PagedVector::getPageIndex(uint64_t recordIndex) const
{
    PRECONDITION(getStatus() == VALID_PV, "Paged Vector must be valid for accessing one of its pages.");
    PRECONDITION(recordIndex < getTotalNumberOfRecords(), "Paged Vector out of bounds");
    PRECONDITION(recordIndex >= getInlineCapacity(), "The record is stored in the main buffer, not in a page");

    /// The pages only hold the records behind the inline ones.
    recordIndex -= getInlineCapacity();
    const auto numPages = getNumberOfPages();

    /// Page i covers records [prevCumSum, cumSum_i); we want the first page where cumSum > recordIndex.
    /// The last page's stored cumulativeSum is stale between writes (only refreshed by appendPageIfFull/updateCumulativeSum*),
    /// so for it we recompute the effective cumSum from penultimate + current numTuples.
    const auto effectiveCumulativeSum = [this, numPages](uint64_t pageIdx) -> uint64_t
    {
        if (pageIdx + 1 < numPages)
        {
            return getCumulativeSum(pageIdx);
        }
        const uint64_t penultimateCumulativeSum = pageIdx > 0 ? getCumulativeSum(pageIdx - 1) : 0;
        return penultimateCumulativeSum + withPage(pageIdx, [](const Page page) { return page.getNumberOfTuples(); });
    };

    const auto pageRange = std::views::iota(uint64_t{0}, numPages);
    /// NOLINTNEXTLINE(misc-include-cleaner): std::ranges::lower_bound lives in <algorithm>, which is already included above.
    const auto it = std::ranges::lower_bound(pageRange, recordIndex + 1, std::ranges::less{}, effectiveCumulativeSum);
    INVARIANT(it != pageRange.end(), "lower_bound failed despite recordIndex < getTotalNumberOfRecords()");
    return *it;
}

void PagedVector::incrementNumberOfRecords()
{
    header().numRecords++;
}

uint64_t PagedVector::getCumulativeSum(const uint64_t pageIndex) const
{
    PRECONDITION(pageIndex + 1 < getNumberOfPages(), "The cumulative sum of the last page is stale.");
    return withPage(pageIndex, [](const Page page) { return page.getCumulativeSum(); });
}

PagedVector::RecordSpan PagedVector::locateRecords(const uint64_t recordIndex) const
{
    const auto totalNumberOfRecords = getTotalNumberOfRecords();
    PRECONDITION(recordIndex < totalNumberOfRecords, "Paged Vector out of bounds");
    const auto inlineCapacity = getInlineCapacity();
    if (recordIndex < inlineCapacity)
    {
        return {
            .firstRecord = getRecordAddress(*buffer, recordIndex),
            .numberOfRecords = std::min(totalNumberOfRecords, inlineCapacity) - recordIndex};
    }
    const auto pageIndex = getPageIndex(recordIndex);
    const uint64_t recordsInFrontOfPage = pageIndex > 0 ? getCumulativeSum(pageIndex - 1) : 0;
    const auto indexInPage = recordIndex - inlineCapacity - recordsInFrontOfPage;
    return buffer->withChildBuffer(
        getPageChildIndex(pageIndex),
        [&](const TupleBufferView page) -> RecordSpan
        {
            auto* const records = page.getAvailableMemoryArea<>().subspan(Page::getHeaderSize()).data();
            /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-bounds-pointer-arithmetic)
            return {
                .firstRecord = reinterpret_cast<int8_t*>(records) + (getTupleSize() * indexInPage),
                .numberOfRecords = page.getNumberOfTuples() - indexInPage};
        });
}

int8_t* PagedVector::reserveRecordSlot(AbstractBufferProvider* bufferProvider)
{
    appendPageIfFull(bufferProvider);
    const auto total = getTotalNumberOfRecords();
    const auto inlineCapacity = getInlineCapacity();
    /// The record goes to the main buffer while it has space, and to the last page after that
    auto page = total < inlineCapacity ? *buffer : buffer->loadChildBuffer(getPageChildIndex(getNumberOfPages() - 1));
    auto* const address = getRecordAddress(page, total < inlineCapacity ? total : (total - inlineCapacity) % getPageCapacity());
    page.setNumberOfTuples(page.getNumberOfTuples() + 1);
    incrementNumberOfRecords();
    return address;
}

bool PagedVector::isEmpty() const
{
    return getTotalNumberOfRecords() == 0;
}
}
