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

#include <ModelCache.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <ios>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <fmt/format.h>
#include <openssl/evp.h>

namespace NES
{

namespace
{
/// Feeds the bytes of a file into `context`; false if the file cannot be read.
bool hashFile(EVP_MD_CTX* context, const std::filesystem::path& path)
{
    std::ifstream file(path, std::ios::binary);
    if (!file.good())
    {
        return false;
    }
    std::vector<char> chunk(1 << 20);
    while (file)
    {
        file.read(chunk.data(), static_cast<std::streamsize>(chunk.size()));
        if (const auto read = file.gcount(); read > 0)
        {
            EVP_DigestUpdate(context, chunk.data(), static_cast<size_t>(read));
        }
    }
    return file.eof();
}
}

std::optional<std::filesystem::path> modelCacheDirectory(const std::string_view kind)
{
    /// NOLINTBEGIN(concurrency-mt-unsafe) read-only environment access
    if (const char* xdg = std::getenv("XDG_CACHE_HOME"); xdg != nullptr && *xdg != '\0')
    {
        return std::filesystem::path{xdg} / "nes" / kind;
    }
    if (const char* home = std::getenv("HOME"); home != nullptr && *home != '\0')
    {
        return std::filesystem::path{home} / ".cache" / "nes" / kind;
    }
    /// NOLINTEND(concurrency-mt-unsafe)
    return std::nullopt;
}

std::optional<std::string> modelCacheKey(const std::filesystem::path& modelPath, const std::string_view recipe)
{
    const std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)> context(EVP_MD_CTX_new(), &EVP_MD_CTX_free);
    if (!context || EVP_DigestInit_ex(context.get(), EVP_sha256(), nullptr) != 1)
    {
        return std::nullopt;
    }
    const auto update = [&](std::string_view text) { EVP_DigestUpdate(context.get(), text.data(), text.size()); };
    update(recipe);
    std::error_code error;
    if (std::filesystem::is_directory(modelPath, error))
    {
        std::vector<std::filesystem::path> files;
        for (const auto& entry : std::filesystem::recursive_directory_iterator(modelPath, error))
        {
            if (entry.is_regular_file(error))
            {
                files.push_back(entry.path());
            }
        }
        if (error)
        {
            return std::nullopt;
        }
        std::ranges::sort(files);
        for (const auto& file : files)
        {
            update(fmt::format("\n{}\n", std::filesystem::relative(file, modelPath, error).string()));
            if (!hashFile(context.get(), file))
            {
                return std::nullopt;
            }
        }
    }
    else if (!hashFile(context.get(), modelPath))
    {
        return std::nullopt;
    }
    std::array<unsigned char, EVP_MAX_MD_SIZE> digest{};
    unsigned int length = 0;
    if (EVP_DigestFinal_ex(context.get(), digest.data(), &length) != 1)
    {
        return std::nullopt;
    }
    std::string hex;
    for (unsigned int index = 0; index < length; ++index)
    {
        hex += fmt::format("{:02x}", digest.at(index));
    }
    return hex;
}

}
