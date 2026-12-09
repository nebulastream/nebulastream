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

#include <Join/NestedLoopStreamTableJoin/RefreshableFileTable.hpp>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <filesystem>
#include <functional>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string_view>
#include <utility>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <DataTypes/UnboundSchema.hpp>
#include <Identifiers/Identifier.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/PagedVector/PagedVector.hpp>
#include <Interface/PagedVector/PagedVectorRef.hpp>
#include <Interface/Record.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Files.hpp>
#include <boost/scope/unique_fd.hpp>
#include <Arena.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatter.hpp>
#include <InputFormatterDescriptor.hpp>
#include <InputFormatterProvider.hpp>

namespace NES
{
namespace
{
class SnapshotBufferProvider final : public AbstractBufferProvider
{
public:
    explicit SnapshotBufferProvider(AbstractBufferProvider& workerBuffers) : workerBuffers(workerBuffers) { }

    [[nodiscard]] BufferManagerType getBufferManagerType() const override { return workerBuffers.get().getBufferManagerType(); }

    [[nodiscard]] size_t getBufferSize() const override { return workerBuffers.get().getBufferSize(); }

    [[nodiscard]] size_t getNumOfPooledBuffers() const override { return 0; }

    [[nodiscard]] size_t getNumOfUnpooledBuffers() const override { return workerBuffers.get().getNumOfUnpooledBuffers(); }

    TupleBuffer getBufferBlocking() override
    {
        if (auto buffer = getBufferNoBlocking())
        {
            return std::move(*buffer);
        }
        throw BufferAllocationFailure("Could not allocate unpooled lookup table buffer of size {}", getBufferSize());
    }

    std::optional<TupleBuffer> getBufferNoBlocking() override { return getUnpooledBuffer(getBufferSize()); }

    std::optional<TupleBuffer> getBufferWithTimeout(std::chrono::milliseconds) override { return getBufferNoBlocking(); }

    std::optional<TupleBuffer> getUnpooledBuffer(size_t bufferSize) override { return workerBuffers.get().getUnpooledBuffer(bufferSize); }

private:
    std::reference_wrapper<AbstractBufferProvider> workerBuffers;
};

TupleBuffer readCsvTable(
    const int descriptor,
    const std::shared_ptr<AbstractBufferProvider>& buffers,
    const InputFormatter& formatter,
    const std::shared_ptr<PagedVectorTupleLayout>& layout)
{
    auto rows = PagedVector::createUnpooled(*buffers, getSizeInBytes(layout->getSchema()));
    PagedVectorRef table{BorrowedNautilusBuffer::from(&rows), layout};
    const auto parse = [&](std::span<char> framed)
    {
        Arena scratch{buffers};
        formatter.readDelimitedRecords(framed, ArenaRef{&scratch}, [&](const Record& row) { table.pushBack(row, buffers.get()); });
    };

    constexpr size_t maxFrameSize = std::numeric_limits<FieldIndex>::max() - 1;
    const auto pageSize = static_cast<size_t>(::getpagesize());
    const auto maxFramePages = maxFrameSize / pageSize;
    const auto maxStagingCapacity = (maxFramePages - 1) * pageSize;
    const auto allocateStaging = [&](const size_t capacity)
    {
        if (auto buffer = buffers->getUnpooledBuffer(capacity))
        {
            return std::move(*buffer);
        }
        throw BufferAllocationFailure("Worker buffer budget could not provide {} bytes for lookup table CSV staging", capacity);
    };

    const char delimiter = formatter.getTupleDelimiter().front();
    const auto chunkSize = buffers->getBufferSize();
    auto capacity = std::min(chunkSize, maxStagingCapacity);
    auto staging = allocateStaging(capacity);
    staging.getAvailableMemoryArea<char>().front() = delimiter;
    size_t used = 1;
    for (;;)
    {
        if (used == capacity)
        {
            if (capacity == maxStagingCapacity)
            {
                throw BufferAllocationFailure("Lookup table CSV staging cannot grow beyond {} unpooled bytes", maxStagingCapacity);
            }
            const auto nextCapacity = capacity + std::min(capacity, maxStagingCapacity - capacity);
            auto grown = allocateStaging(nextCapacity);
            std::ranges::copy(staging.getAvailableMemoryArea<char>().first(used), grown.getAvailableMemoryArea<char>().begin());
            staging = std::move(grown);
            capacity = nextCapacity;
        }

        const auto bytes = staging.getAvailableMemoryArea<char>().first(capacity);
        const auto remaining = bytes.subspan(used, std::min(chunkSize, capacity - used));
        const auto count = ::read(descriptor, remaining.data(), remaining.size());
        if (count < 0 && errno == EINTR)
        {
            continue;
        }
        if (count < 0)
        {
            throw CannotOpenSource("Cannot read lookup table: {}", getErrorMessageFromERRNO());
        }
        if (count == 0)
        {
            if (used > 1)
            {
                remaining.front() = delimiter;
                parse(bytes.first(used + 1));
            }
            break;
        }
        const auto readSize = static_cast<size_t>(count);
        const auto last = std::string_view{remaining.data(), readSize}.rfind(delimiter);
        if (last == std::string_view::npos)
        {
            used += readSize;
            continue;
        }
        const auto end = used + last;
        parse(bytes.first(end + 1));
        const auto suffix = bytes.subspan(end, readSize - last);
        std::ranges::copy(suffix, bytes.begin());
        used = suffix.size();
    }
    return rows;
}
}

struct RefreshableFileTable::Snapshot
{
    boost::scope::unique_fd file;
    dev_t device;
    ino_t inode;
    TupleBuffer rows;

    [[nodiscard]] bool matches(const struct stat& info) const { return device == info.st_dev && inode == info.st_ino; }
};

RefreshableFileTable::RefreshableFileTable(std::filesystem::path path, Loader load) : path(std::move(path)), load(std::move(load))
{
}

RefreshableFileTable::Loader RefreshableFileTable::csvLoader(
    const InputFormatterDescriptor& format, std::shared_ptr<TupleBufferRef> bufferRef, std::shared_ptr<PagedVectorTupleLayout> layout)
{
    if (format.getInputFormatterType() != Identifier::parse("CSV"))
    {
        throw UnsupportedQuery("Refreshable JOIN TABLE requires a CSV File source");
    }
    auto formatter = std::dynamic_pointer_cast<InputFormatter>(provideInputFormatter(format, std::move(bufferRef)));
    INVARIANT(formatter && formatter->getTupleDelimiter().size() == 1, "Expected a CSV input formatter");
    return [formatter = std::move(formatter), layout = std::move(layout)](const int descriptor, const auto& workerBuffers)
    { return readCsvTable(descriptor, std::make_shared<SnapshotBufferProvider>(*workerBuffers), *formatter, layout); };
}

RefreshableFileTable::~RefreshableFileTable() = default;

TupleBuffer RefreshableFileTable::pin(const std::shared_ptr<AbstractBufferProvider>& buffers)
{
    const std::scoped_lock lock(mutex);
    struct stat info{};
    if (::stat(path.c_str(), &info) == -1)
    {
        throw CannotOpenSource("Cannot stat lookup table {}: {}", path.string(), getErrorMessageFromERRNO());
    }
    if (current && current->matches(info))
    {
        return current->rows;
    }

    /// NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg) POSIX open, without O_CREAT.
    boost::scope::unique_fd file{::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NONBLOCK)};
    if (!file || ::fstat(file.get(), &info) == -1)
    {
        throw CannotOpenSource("Cannot open lookup table {}: {}", path.string(), getErrorMessageFromERRNO());
    }
    if (!S_ISREG(info.st_mode))
    {
        throw CannotOpenSource("Expected a regular file for lookup table {}", path.string());
    }
    if (current && current->matches(info))
    {
        return current->rows;
    }

    auto rows = load(file.get(), buffers);
    current = std::make_unique<Snapshot>(std::move(file), info.st_dev, info.st_ino, std::move(rows));
    return current->rows;
}
}
