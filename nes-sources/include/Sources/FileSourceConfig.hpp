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

#include <expected>
#include <filesystem>
#include <Sources/SourceDescriptor.hpp>
#include <Util/ReflectionFwd.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

class InstantiatedConfig;

struct FileSourceConfig
{
    std::filesystem::path filePath;
    bool bounded{false};
    bool refreshable{false};

    [[nodiscard]] bool isRefreshable() const noexcept { return refreshable; }

    static std::expected<FileSourceConfig, Exception> fromConfig(const InstantiatedConfig& config);

    [[nodiscard]] SourceBoundedness getBoundedness() const noexcept
    {
        return bounded ? SourceBoundedness::Bounded : SourceBoundedness::Unknown;
    }
};

template <>
struct Unreflector<FileSourceConfig>
{
    FileSourceConfig operator()(const Reflected& data, const ReflectionContext& context) const;
};
}
