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

#include <CodonCompileCache.hpp>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <fstream>
#include <ios>
#include <iterator>
#include <mutex>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <vector>
#include <unistd.h>
#include <Util/Logger/Logger.hpp>
#include <fmt/format.h>
#include <llvm/ADT/ArrayRef.h>
#include <llvm/Support/xxhash.h>
#include <CodonCacheIdentity.hpp>
#include <PythonUdfFilesystem.hpp>
#include <UdfDescriptor.hpp>

namespace NES::CodonCompileCache
{

namespace
{

/// Bumped when the entry format or the meaning of a key changes.
constexpr std::string_view formatVersion = "nes-codon-compile-cache-2";
constexpr std::string_view entryMagic = "NESCCC1\n";
/// Stands for the entry point name in the hashed source.
constexpr std::string_view symbolPlaceholder = "\x01nes-udf-symbol\x01";

/// Environment variables that change what Codon compiles or where it looks for modules.
constexpr std::array environmentInputs{
    "NES_CODON_DEBUG",
    "NES_CODON_DISABLED_PASSES",
    "NES_CODON_FRESH_COMPILER",
    "NES_CODON_PYTHON_PATH",
    "NES_CODON_PYTHON_OVERLAYS",
    "NES_TMP_NO_ISOLATE",
};

std::string getEnvironment(const char* name)
{
    const char* value = std::getenv(name); /// NOLINT(concurrency-mt-unsafe)
    return value == nullptr ? std::string{} : std::string{value};
}

bool enabled()
{
    const auto value = getEnvironment("NES_UDF_CACHE");
    return value != "0" && value != "off" && value != "OFF";
}

std::filesystem::path directory()
{
    if (auto value = getEnvironment("NES_UDF_CACHE_DIR"); !value.empty())
    {
        return value;
    }
    if (auto xdg = getEnvironment("XDG_CACHE_HOME"); !xdg.empty())
    {
        return std::filesystem::path{xdg} / "nebulastream" / "udf-cache";
    }
    if (auto home = getEnvironment("HOME"); !home.empty())
    {
        return std::filesystem::path{home} / ".cache" / "nebulastream" / "udf-cache";
    }
    return std::filesystem::temp_directory_path() / "nebulastream-udf-cache";
}

uintmax_t maximumBytes()
{
    constexpr uintmax_t defaultMegabytes = 4096;
    const auto value = getEnvironment("NES_UDF_CACHE_MAX_MB");
    uintmax_t megabytes = defaultMegabytes;
    if (!value.empty())
    {
        try
        {
            megabytes = std::stoull(value);
        }
        catch (const std::exception&)
        {
            megabytes = defaultMegabytes;
        }
    }
    return megabytes * 1024 * 1024;
}

std::string hashHex(std::string_view data)
{
    const auto hash = llvm::xxh3_128bits(llvm::ArrayRef{reinterpret_cast<const uint8_t*>(data.data()), data.size()});
    return fmt::format("{:016x}{:016x}", hash.high64, hash.low64);
}

std::optional<std::string> readFile(const std::filesystem::path& path)
{
    std::ifstream file{path, std::ios::binary};
    if (!file)
    {
        return std::nullopt;
    }
    return std::string{std::istreambuf_iterator<char>{file}, std::istreambuf_iterator<char>{}};
}

/// The content hash of a regular file, or nullopt if it is none.
std::optional<std::string> fileHash(const std::filesystem::path& path)
{
    std::error_code errorCode;
    if (!std::filesystem::is_regular_file(path, errorCode))
    {
        return std::nullopt;
    }
    const auto content = readFile(path);
    return content ? std::make_optional(hashHex(*content)) : std::nullopt;
}

/// The content hash of a library that the compiler loads, computed once per process: a relinked library with the same
/// content keeps the cache.
std::string libraryHash(const std::string& path)
{
    static std::mutex mutex;
    static std::unordered_map<std::string, std::string> hashes;
    const std::scoped_lock lock(mutex);
    if (const auto found = hashes.find(path); found != hashes.end())
    {
        return found->second;
    }
    auto hash = fileHash(path).value_or("missing");
    hashes.emplace(path, hash);
    return hash;
}

void replaceAll(std::string& text, std::string_view from, std::string_view to)
{
    if (from.empty())
    {
        return;
    }
    for (auto position = text.find(from); position != std::string::npos; position = text.find(from, position + to.size()))
    {
        text.replace(position, from.size(), to);
    }
}

/// Length-prefixed strings: the bitcode is binary.
void writeField(std::string& out, std::string_view field)
{
    out += fmt::format("{}\n", field.size());
    out += field;
}

std::optional<std::string> readField(std::string_view& in)
{
    const auto newline = in.find('\n');
    if (newline == std::string_view::npos)
    {
        return std::nullopt;
    }
    size_t size = 0;
    try
    {
        size = std::stoull(std::string{in.substr(0, newline)});
    }
    catch (const std::exception&)
    {
        return std::nullopt;
    }
    in.remove_prefix(newline + 1);
    if (in.size() < size)
    {
        return std::nullopt;
    }
    std::string field{in.substr(0, size)};
    in.remove_prefix(size);
    return field;
}

std::filesystem::path entryPath(const std::string& key)
{
    return directory() / (key + ".entry");
}

/// Removes the least recently used entries (by modification time; a hit updates it) above the size limit.
void evict()
{
    const auto limit = maximumBytes();
    std::vector<std::pair<std::filesystem::file_time_type, std::filesystem::path>> entries;
    uintmax_t total = 0;
    std::error_code errorCode;
    for (const auto& entry : std::filesystem::directory_iterator{directory(), errorCode})
    {
        if (entry.path().extension() != ".entry")
        {
            continue;
        }
        total += entry.file_size(errorCode);
        entries.emplace_back(entry.last_write_time(errorCode), entry.path());
    }
    if (total <= limit)
    {
        return;
    }
    std::ranges::sort(entries);
    for (const auto& [time, path] : entries)
    {
        if (total <= limit * 3 / 4)
        {
            break;
        }
        const auto size = std::filesystem::file_size(path, errorCode);
        if (std::filesystem::remove(path, errorCode))
        {
            total -= size;
        }
    }
}

}

std::optional<std::string> key(
    const std::string& source,
    const std::string& symbol,
    const std::vector<std::string>& importPaths,
    const bool pythonCompat,
    const std::vector<std::string>& libraries)
{
    if (!enabled())
    {
        return std::nullopt;
    }
    std::string input{formatVersion};
    input += '\n';
    /// The build part: the UDF compiler, the Codon plugins and SDK, and the Codon library (see HashCodonCacheInputs.cmake).
    /// Not the whole executable, so that rebuilding NES does not invalidate the cache.
    input += fmt::format("build={}\n", BuildIdentity);
    for (const auto& library : libraries)
    {
        input += fmt::format("{}={}\n", library, libraryHash(library));
    }
    for (const auto* name : environmentInputs)
    {
        input += fmt::format("{}={}\n", name, getEnvironment(name));
    }
    input += fmt::format("python_compat={}\n", pythonCompat);
    for (const auto& importPath : importPaths)
    {
        writeField(input, std::filesystem::absolute(importPath).lexically_normal().string());
    }
    /// The entry point name counts the UDFs of a process; lowering renames it anyway.
    auto normalized = source;
    replaceAll(normalized, symbol, symbolPlaceholder);
    writeField(input, normalized);
    return hashHex(input);
}

std::optional<CompiledInlineUdf> lookup(const std::string& key)
{
    const auto path = entryPath(key);
    const auto content = readFile(path);
    if (!content)
    {
        return std::nullopt;
    }
    std::string_view in{*content};
    if (!in.starts_with(entryMagic))
    {
        return std::nullopt;
    }
    in.remove_prefix(entryMagic.size());
    auto symbol = readField(in);
    auto pipelineBitcode = readField(in);
    auto interpreterBitcode = readField(in);
    auto count = readField(in);
    if (!symbol || !pipelineBitcode || !interpreterBitcode || !count)
    {
        return std::nullopt;
    }
    size_t files = 0;
    try
    {
        files = std::stoull(*count);
    }
    catch (const std::exception&)
    {
        return std::nullopt;
    }
    for (size_t i = 0; i < files; ++i)
    {
        const auto file = readField(in);
        const auto hash = readField(in);
        if (!file || !hash)
        {
            return std::nullopt;
        }
        /// An empty hash means the file was absent.
        const auto current = fileHash(*file);
        if (hash->empty() ? current.has_value() : current != *hash)
        {
            return std::nullopt;
        }
    }
    std::error_code errorCode;
    std::filesystem::last_write_time(path, std::filesystem::file_time_type::clock::now(), errorCode);
    return CompiledInlineUdf{
        .symbol = std::move(*symbol), .pipelineBitcode = std::move(*pipelineBitcode), .interpreterBitcode = std::move(*interpreterBitcode)};
}

void store(const std::string& key, const CompiledInlineUdf& compiled, const std::vector<CodonFileAccess>& fileAccesses)
{
    try
    {
        std::string out{entryMagic};
        writeField(out, compiled.symbol);
        writeField(out, compiled.pipelineBitcode);
        writeField(out, compiled.interpreterBitcode);
        writeField(out, std::to_string(fileAccesses.size()));
        for (const auto& access : fileAccesses)
        {
            writeField(out, access.path);
            /// The content now: a file that changed during the compile does not match later, which only costs a compile.
            const auto hash = access.present ? fileHash(access.path) : std::nullopt;
            if (access.present && !hash)
            {
                return;
            }
            writeField(out, hash.value_or(""));
        }
        const auto target = entryPath(key);
        std::filesystem::create_directories(target.parent_path());
        /// Written beside the target and renamed, so that a concurrent reader sees the old entry or the whole new one.
        const auto temporary = target.parent_path() / fmt::format("{}.{}.tmp", key, ::getpid());
        {
            std::ofstream file{temporary, std::ios::binary | std::ios::trunc};
            file.write(out.data(), static_cast<std::streamsize>(out.size()));
            if (!file)
            {
                std::error_code errorCode;
                std::filesystem::remove(temporary, errorCode);
                NES_WARNING("Could not write the Codon compile cache entry {}", temporary.string());
                return;
            }
        }
        std::filesystem::rename(temporary, target);
        evict();
    }
    catch (const std::exception& exception)
    {
        NES_WARNING("Could not store a Codon compile cache entry: {}", exception.what());
    }
}

}
