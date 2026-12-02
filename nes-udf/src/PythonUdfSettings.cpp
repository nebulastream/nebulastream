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

#include <PythonUdfSettings.hpp>

#include <mutex>
#include <utility>

namespace NES
{

namespace
{
struct ProcessSettings
{
    std::mutex mutex;
    PythonUdfSettings settings;
};

ProcessSettings& processSettings()
{
    static ProcessSettings instance;
    return instance;
}
}

void setPythonUdfSettings(PythonUdfSettings settings)
{
    auto& process = processSettings();
    const std::scoped_lock lock(process.mutex);
    process.settings = std::move(settings);
}

PythonUdfSettings getPythonUdfSettings()
{
    auto& process = processSettings();
    const std::scoped_lock lock(process.mutex);
    return process.settings;
}

}
