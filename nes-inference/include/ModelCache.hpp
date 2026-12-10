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

#include <filesystem>
#include <optional>
#include <string>
#include <string_view>

namespace NES
{

/// The directory of the cache `kind` of converted models: $XDG_CACHE_HOME/nes/`kind` or ~/.cache/nes/`kind`. nullopt without a home.
std::optional<std::filesystem::path> modelCacheDirectory(std::string_view kind);

/// The cache key of a conversion: SHA-256 over `recipe` (the converter, its version and its options) and the content of the model (a
/// file, or every file of a directory with its relative path, in sorted order). nullopt if the model cannot be read. Weights that an
/// ONNX file keeps in other files are not part of the key.
std::optional<std::string> modelCacheKey(const std::filesystem::path& modelPath, std::string_view recipe);

}
