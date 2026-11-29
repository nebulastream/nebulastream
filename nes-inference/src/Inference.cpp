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

#include <Inference.hpp>

#include <expected>
#include <filesystem>
#include <mutex>
#include <string>
#include <system_error>
#include <unordered_map>

#include <OpenVINO/OpenVinoImporter.hpp>
#include <Model.hpp>
#include <ModelAccess.hpp>

namespace NES
{

namespace
{

/// The importer's ctor forks a `--version` subprocess for tool discovery, so
/// amortize across calls by keeping one instance per process.
const OpenVinoImporter& sharedImporter()
{
    static const OpenVinoImporter Instance;
    return Instance;
}

}

std::expected<ImportedModel, ImportError> importModel(const std::filesystem::path& modelPath)
{
    return sharedImporter().importModel(modelPath);
}

std::expected<ImportedModel, ImportError> importModelCached(const std::filesystem::path& modelPath)
{
    struct Entry
    {
        std::filesystem::file_time_type modified;
        ImportedModel model;
    };
    static std::mutex mutex;
    static std::unordered_map<std::string, Entry> cache;

    std::error_code error;
    const auto canonical = std::filesystem::weakly_canonical(modelPath, error);
    const auto key = (error ? modelPath : canonical).string();
    const auto modified = std::filesystem::last_write_time(modelPath, error);
    /// One import at a time: an import of the same model by another thread would only repeat the work.
    const std::scoped_lock lock(mutex);
    if (const auto found = cache.find(key); found != cache.end() && !error && found->second.modified == modified)
    {
        return found->second.model;
    }
    auto imported = importModel(modelPath);
    if (imported && !error)
    {
        cache.insert_or_assign(key, Entry{.modified = modified, .model = *imported});
    }
    return imported;
}

std::expected<CompiledModel, CompileError> compileModel(const ImportedModel& imported)
{
    /// OpenVINO consumes the IR produced at import time as-is; there is no separate
    /// ahead-of-time compilation step, so the payload just moves to the compiled stage.
    return detail::ModelAccess::compileFrom(imported);
}

}
