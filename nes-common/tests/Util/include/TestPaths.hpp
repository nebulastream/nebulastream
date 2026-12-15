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
#include <string_view>

namespace NES::Testing
{

/// Paths in the source and build folders of this checkout, for test data and test results.
/// Only TestPaths.cpp compiles in the absolute folders. A compiler cache that removes the checkout path from its keys
/// (SCCACHE_BASEDIRS) can then share every other test object between checkouts at different paths.
/// Do not add a compile definition with an absolute path to a test target: each object of that target then has its own cache entry per checkout.
std::filesystem::path sourcePath(std::string_view pathInSourceFolder);
std::filesystem::path binaryPath(std::string_view pathInBuildFolder);

}
