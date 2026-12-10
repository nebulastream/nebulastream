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
#include <string>
#include <string_view>

#include <dlfcn.h>

namespace NES::Gpu
{

/// Opens a library of TensorRT or the CUDA runtime by its soname: first by its full path in the directory that the build fetched them
/// into (cmake/FetchGpuLibraries.cmake), then from the library path. Returns nullptr if neither has it (see dlerror).
inline void* openGpuLibrary(const std::string_view soname)
{
#ifdef NES_GPU_LIBRARY_DIR
    const auto fetched = std::filesystem::path(NES_GPU_LIBRARY_DIR) / soname;
    if (void* handle = dlopen(fetched.c_str(), RTLD_NOW | RTLD_GLOBAL); handle != nullptr)
    {
        return handle;
    }
#endif
    return dlopen(std::string(soname).c_str(), RTLD_NOW | RTLD_GLOBAL);
}

}
