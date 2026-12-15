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

#include <string>

/// The folders of this checkout that the systest defaults point to.
/// Only SystestPaths.cpp compiles in the absolute folders. A compiler cache that removes the checkout path from its keys
/// (SCCACHE_BASEDIRS) can then share every other systest object between checkouts at different paths.
namespace NES::SystestPaths
{
/// The CMake build folder.
std::string binaryDir();
/// The folder that test names are relative to (nes-systests/).
std::string testDiscoverDir();
/// The folder with the external test data.
std::string externalDataDir();
/// The folder with the systest configuration files (nes-systests/configs).
std::string configurationDir();
}
