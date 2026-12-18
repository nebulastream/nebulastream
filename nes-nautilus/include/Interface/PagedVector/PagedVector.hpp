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
#include <utility>
#include <vector>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

struct PagedVectorConfig
{
    /// The size of each page buffer.
    /// It has to hold the page header and at least one record.
    uint64_t pageSize;
    uint64_t tupleSize;
};

/// This class provides a dynamically growing stack/list data structure of entries.
/// Entries consume a fixed size, which has to be smaller than the page size.
/// Additionally to the fixed data types, this PagedVector also supports variable sized data by attaching child buffers to the pages.
///
/// To read and write records to the PagedVector, the PagedVectorRef class should ONLY be used.
///
/// A PagedVector is a view of its main buffer and takes no reference to it or to its pages, so its accessors cost no atomic operations.
/// It holds a pointer to the caller's TupleBuffer, which must stay alive and keep holding the main buffer while the view is in use.
class PagedVector
{
public:
    /// @brief This class represents a single page of the paged vector.
    /// Pages store fixed-sized data directly. Varsized data is stored into buffers that are attached to the page as children buffers.
    /// Each page contains the cumulative sum in its header.
    struct Page
    {
        static void init(TupleBuffer buffer);
        static Page load(TupleBufferView buffer);

        static uint64_t getHeaderSize() { return sizeof(Header); }

        [[nodiscard]] size_t getCumulativeSum() const;
        void setCumulativeSum(size_t newCumulativeSum);

        [[nodiscard]] uint64_t getNumberOfTuples() const;

    private:
        explicit Page(const TupleBufferView buffer) : buffer(buffer) { }

        struct Header
        {
            uint64_t cumulativeSum;

            explicit Header(uint64_t cumulativeSum) : cumulativeSum(cumulativeSum) { }
        };

        [[nodiscard]] Header& header() { return *buffer.getAvailableMemoryArea<Header>().data(); }

        [[nodiscard]] const Header& header() const { return *buffer.getAvailableMemoryArea<Header>().data(); }

        TupleBufferView buffer;
    };

    /// Paged Vector magic numbers
    static constexpr auto VALID_PV = 8254372433832867;
    static constexpr auto INVALID_PV = 0;

    /// @brief Allocates the main buffer of a new, empty paged vector, which is a pooled buffer.
    /// Use load() to access it.
    /// @throws BufferAllocationFailure if no pooled buffer is available.
    static TupleBuffer allocate(AbstractBufferProvider& bufferProvider, const PagedVectorConfig& config);

    /// @brief Returns a view of the paged vector in `buffer`, which must outlive it.
    static PagedVector load(const TupleBuffer& buffer)
    {
        /// The view writes through the buffer like a TupleBuffer copy of it would, which a const TupleBuffer& has always allowed.
        return PagedVector(const_cast<TupleBuffer*>(&buffer)); /// NOLINT(cppcoreguidelines-pro-type-const-cast)
    }

    /// A view of a temporary would point at a destroyed TupleBuffer after the statement.
    static PagedVector load(const TupleBuffer&&) = delete;

    /// A view cannot be copied or moved, so it cannot leave the scope that loads it, which holds the main buffer.
    PagedVector(const PagedVector&) = delete;
    PagedVector(PagedVector&&) = delete;
    PagedVector& operator=(const PagedVector&) = delete;
    PagedVector& operator=(PagedVector&&) = delete;
    ~PagedVector() = default;

    /// @brief Appends a new page to the pages vector if the last page is full.
    void appendPageIfFull(AbstractBufferProvider* bufferProvider);

    /// @brief Appends copies of the records of `other` to this, as pages.
    /// Records cannot be appended to this afterwards.
    void copyPagesFrom(AbstractBufferProvider& bufferProvider, const PagedVector& other);

    /// @brief Appends the records of `other` to this PagedVector and marks `other` as invalid.
    /// Records cannot be appended to this afterwards.
    /// The pages of `other` become child buffers of this.
    /// They stay children of the main buffer of `other` as well, until the caller releases that buffer.
    /// The caller must not use `other` again.
    void movePagesFrom(AbstractBufferProvider& bufferProvider, PagedVector& other);

    [[nodiscard]] uint64_t getStatus() const { return header().status; }

    [[nodiscard]] uint64_t getTotalNumberOfRecords() const
    {
        PRECONDITION(getStatus() == VALID_PV, "Paged Vector must be valid for accessing total number of records.");
        return header().numRecords;
    }

    /// @brief Counts one record that was written to the main buffer or the last page. Writers have to call this for every record they add.
    void incrementNumberOfRecords();

    [[nodiscard]] uint64_t getNumberOfPages() const
    {
        PRECONDITION(getStatus() == VALID_PV, "Paged Vector must be valid for accessing total number of records.");
        return header().numPages;
    }

    /// @brief Returns the size of the buffer for each one of the paged vector's pages.
    [[nodiscard]] uint64_t getPageBufferSize() const { return header().pageBufferSize; }

    [[nodiscard]] uint64_t getTupleSize() const { return header().tupleSize; }

    [[nodiscard]] uint64_t getPageCapacity() const { return header().pageCapacity; }

    /// @brief The number of records that the main buffer stores at most, behind its header.
    [[nodiscard]] uint64_t getInlineCapacity() const { return header().inlineCapacity; }

    /// @brief The child index of a page in the main buffer
    [[nodiscard]] ChildBufferIndex getPageChildIndex(const uint64_t pageIndex) const
    {
        return ChildBufferIndex{static_cast<uint32_t>(header().firstPageChildIndex + pageIndex)};
    }

    /// @brief Records that are stored one after the other in the main buffer or in one page.
    struct RecordSpan
    {
        int8_t* firstRecord;
        uint64_t numberOfRecords;
    };

    /// @brief The record at position `recordIndex` and the records behind it in the main buffer or page that stores it.
    [[nodiscard]] RecordSpan locateRecords(uint64_t recordIndex) const;
    /// @brief Makes room for one more record, counts it and returns its address.
    /// Appends a page if the last one is full.
    /// The caller writes the record to the address. This is the runtime counterpart of PagedVectorRef::pushBack for records without var sized data.
    [[nodiscard]] int8_t* reserveRecordSlot(AbstractBufferProvider* bufferProvider);

    /// @brief The address of the record at `indexInPage` in `page`, which is either one of the pages or the main buffer.
    [[nodiscard]] int8_t* getRecordAddress(const TupleBuffer& page, const uint64_t indexInPage) const
    {
        /// The main buffer has the header of the paged vector in front of its records, the pages the header of a page.
        const auto* const pageStart = page.getAvailableMemoryArea<>().data();
        const auto* const mainStart = buffer->getAvailableMemoryArea<>().data();
        const uint64_t headerSize = pageStart == mainStart ? sizeof(Header) : Page::getHeaderSize();
        /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-reinterpret-cast, cppcoreguidelines-pro-bounds-pointer-arithmetic,cppcoreguidelines-pro-type-const-cast)
        return reinterpret_cast<int8_t*>(const_cast<std::byte*>(pageStart)) + headerSize + (header().tupleSize * indexInPage);
    }

    [[nodiscard]] bool isEmpty() const;
    /// @brief Returns the index of the page that stores the record at the given global record index.
    [[nodiscard]] size_t getPageIndex(uint64_t recordIndex) const;
    /// @brief The number of records in the pages up to and including the page at `pageIndex`, as stored in its header.
    [[nodiscard]] uint64_t getCumulativeSum(uint64_t pageIndex) const;

private:
    struct Header
    {
        uint64_t status;
        uint64_t numPages;
        /// Number of records in the main buffer and all pages, which saves loading pages to count them.
        uint64_t numRecords = 0;
        uint64_t pageBufferSize;
        uint64_t pageCapacity;
        uint64_t tupleSize;
        /// Number of records that are stored behind the header of the main buffer. Pages only hold the records after these.
        uint64_t inlineCapacity = 0;
        /// The child index of the first page in the main buffer, as the children in front of it belong to the inline records.
        uint32_t firstPageChildIndex = 0;
        /// Appending finds the slot of a record by assuming that all pages before the last one are full.
        /// copyPagesFrom and movePagesFrom can leave a page that is not full in front of the last one, so they clear this.
        bool acceptsRecords = true;

        Header(uint64_t numPages, uint64_t bufferSize, uint64_t tupleSize)
            : numPages(numPages), pageBufferSize(bufferSize), tupleSize(tupleSize)
        {
            PRECONDITION(bufferSize > Page::getHeaderSize() + tupleSize, "At least one tuple has to fit on a page!");
            const uint64_t effectiveSpace = bufferSize - Page::getHeaderSize();
            pageCapacity = effectiveSpace / tupleSize;
            status = VALID_PV;
        }
    };

    explicit PagedVector(TupleBuffer* buffer) : buffer(buffer), headerPtr(buffer->getAvailableMemoryArea<Header>().data()) { }

    [[nodiscard]] Header& header() { return *headerPtr; }

    [[nodiscard]] const Header& header() const { return *headerPtr; }

    /// @brief Calls `function` with the page at `pageIndex`, without taking a reference to it.
    template <typename Function>
    decltype(auto) withPage(const uint64_t pageIndex, Function&& function) const
    {
        return buffer->withChildBuffer(
            getPageChildIndex(pageIndex), [&](const TupleBufferView page) { return std::invoke(function, Page::load(page)); });
    }

    [[nodiscard]] TupleBuffer inlineRecordsAsPage(AbstractBufferProvider& bufferProvider) const;

    void appendPage(TupleBuffer& page);

    /// @brief We use a cumulative sum to increase the speed of findIdx for an entry pos
    void updateCumulativeSumLastItem() const;
    void updateCumulativeSumAllPages() const;
    void addNewPage(AbstractBufferProvider* bufferProvider, uint64_t bufferSize);

    TupleBuffer* buffer;
    /// Resolved once in the constructor: reading the header is on the path of every record access.
    Header* headerPtr;
};

}
