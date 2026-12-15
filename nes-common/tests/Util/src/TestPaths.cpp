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

#include <TestPaths.hpp>

#include <filesystem>
#include <string_view>

namespace NES::Testing
{

std::filesystem::path sourcePath(const std::string_view pathInSourceFolder)
{
    return std::filesystem::path(NES_TEST_SOURCE_DIR) / pathInSourceFolder;
}

std::filesystem::path binaryPath(const std::string_view pathInBuildFolder)
{
    return std::filesystem::path(NES_TEST_BINARY_DIR) / pathInBuildFolder;
}

}
