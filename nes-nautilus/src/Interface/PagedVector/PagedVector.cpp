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

void PagedVector::init(TupleBuffer buffer, uint64_t pageBufferSize, uint64_t tupleSize, const bool inlineRecords)
{
    auto* const header = new (buffer.getAvailableMemoryArea<Header>().data()) Header(0, pageBufferSize, tupleSize);
    buffer.setNumberOfTuples(0);
    if (inlineRecords and buffer.getBufferSize() > sizeof(Header))
    {
        header->inlineCapacity = (buffer.getBufferSize() - sizeof(Header)) / tupleSize;
    }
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

void PagedVector::copyPagesFrom(AbstractBufferProvider& bufferProvider, const PagedVector& other)
{
    /// NOLINTNEXTLINE(readability-simplify-boolean-expr): clang-tidy sees the negated PRECONDITION expansion.
    PRECONDITION(
        header().status == VALID_PV and other.header().status == VALID_PV,
        "Both paged vectors have to be valid and properly initialized to copy pages.");
    PRECONDITION(header().inlineCapacity == 0 and other.header().inlineCapacity == 0, "Vectors with an inline page cannot copy pages.");
    const uint64_t numPagesToCopy = other.getNumberOfPages();

    for (uint64_t pageIdx = 0; pageIdx < numPagesToCopy; ++pageIdx)
    {
        auto sourcePage = other.buffer->loadChildBuffer(other.getPageChildIndex(pageIdx));
        auto destPage = deepCopyBuffer(sourcePage, bufferProvider);
        std::ignore = buffer->storeChildBuffer(destPage);
        header().numPages++;
    }
    header().numRecords += other.header().numRecords;
    updateCumulativeSumAllPages();
}

void PagedVector::movePagesFrom(PagedVector& other)
{
    /// NOLINTNEXTLINE(readability-simplify-boolean-expr): clang-tidy sees the negated PRECONDITION expansion.
    PRECONDITION(
        header().status == VALID_PV and other.header().status == VALID_PV,
        "Both paged vectors have to be valid and properly initialized to move pages.");
    PRECONDITION(header().inlineCapacity == 0 and other.header().inlineCapacity == 0, "Vectors with an inline page cannot move pages.");
    const uint64_t numPages = other.getNumberOfPages();
    for (uint64_t i = 0; i < numPages; ++i)
    {
        auto otherPageBuffer = other.buffer->loadChildBuffer(other.getPageChildIndex(i));
        std::ignore = buffer->storeChildBuffer(otherPageBuffer);
        header().numPages++;
    }
    header().numRecords += other.header().numRecords;
    updateCumulativeSumAllPages();
    other.header().status = INVALID_PV;
}

uint64_t PagedVector::getMainBufferSize()
{
    return sizeof(Header);
}

void PagedVector::addNewPage(AbstractBufferProvider* bufferProvider, const uint64_t bufferSize)
{
    /// Either no pages exist, or the last page is full so allocate a new one
    auto page = getBuffer(bufferSize, *bufferProvider);
    updateCumulativeSumLastItem();
    Page::init(page);
    if (getNumberOfPages() == 0)
    {
        /// The children of the main buffer so far belong to the inline records.
        header().firstPageChildIndex = buffer->getNumberOfChildBuffers();
    }
    std::ignore = buffer->storeChildBuffer(page);
    header().numPages++;
}

void PagedVector::appendPageIfFull(AbstractBufferProvider* bufferProvider)
{
    PRECONDITION(bufferProvider != nullptr, "BufferProvider can not be null.");
    PRECONDITION(getStatus() == VALID_PV, "Paged Vector must be valid for appending new pages.");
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
    /// The page must be exactly as large as the capacity computed at init assumes.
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

bool PagedVector::isEmpty() const
{
    return getTotalNumberOfRecords() == 0;
}
}
