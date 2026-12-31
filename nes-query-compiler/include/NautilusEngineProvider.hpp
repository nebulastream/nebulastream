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

#include <map>
#include <memory>
#include <mutex>
#include <string>

#include <Util/DumpMode.hpp>
#include <Util/ExecutionConfiguration.hpp>
#include <nautilus/Engine.hpp>
#include <options.hpp>

namespace NES
{

/// Creates the nautilus engines that compile pipelines.
/// With caching, all pipelines that are compiled with the same options share one engine. A nautilus engine keeps the code that it compiled
/// and reuses it for each later pipeline whose code only differs in addresses (nautilus' cache plugin).
/// See docs/technical/nautilus_module_cache.md.
class NautilusEngineProvider
{
public:
    struct Settings
    {
        /// Whether pipelines may share an engine and thereby compiled code.
        bool cache = true;
        /// Directory in which the engines store compiled code for other processes; empty to not store any.
        /// NOLINTNEXTLINE(readability-redundant-member-init) without it, the compiler rejects initializers that leave out this field
        std::string cacheDirectory{};
        /// Whether compiled code can be profiled with perf.
        bool perf = false;
    };

    explicit NautilusEngineProvider(Settings settings);

    /// Thread-safe.
    std::shared_ptr<const nautilus::engine::NautilusEngine>
    getEngine(const ExecutionConfiguration& executionConfiguration, const DumpMode& dumpMode);

private:
    [[nodiscard]] nautilus::engine::Options
    createOptions(const ExecutionConfiguration& executionConfiguration, const DumpMode& dumpMode) const;

    Settings settings;
    std::mutex mutex;
    /// The shared engines, by whether they inline proxy functions, which is the only option of a cached engine that a query can differ in.
    std::map<bool, std::shared_ptr<const nautilus::engine::NautilusEngine>> cachingEngines;
};

}
