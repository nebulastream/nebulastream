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

namespace NES::SystestPaths
{

/// The CMake build directory.
std::filesystem::path binaryDir();
/// The directory that test names are relative to (nes-systests/).
std::filesystem::path testDiscoverDir();
/// The directory resolved by CMake ExternalData, which may live outside the repository.
std::filesystem::path externalDataDir();
/// The systest configuration directory (nes-systests/configs).
std::filesystem::path configurationDir();

}
