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

#include <cerrno>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <mutex>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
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

    const char delimiter = formatter.getTupleDelimiter().front();
    std::string pending(1, delimiter);
    std::vector<char> chunk(buffers->getBufferSize());
    for (;;)
    {
        const auto count = ::read(descriptor, chunk.data(), chunk.size());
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
            if (pending.size() > 1)
            {
                pending.push_back(delimiter);
                parse(pending);
            }
            break;
        }
        const auto previousSize = pending.size();
        const std::string_view bytes{chunk.data(), static_cast<size_t>(count)};
        pending.append(bytes);
        const auto last = bytes.rfind(delimiter);
        if (last != std::string_view::npos)
        {
            const auto end = previousSize + last;
            parse(std::span(pending).first(end + 1));
            pending.erase(0, end);
        }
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
    return [formatter = std::move(formatter), layout = std::move(layout)](const int descriptor, const auto& buffers)
    { return readCsvTable(descriptor, buffers, *formatter, layout); };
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

    // NOLINTNEXTLINE(cppcoreguidelines-pro-type-vararg) POSIX open, without O_CREAT.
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
