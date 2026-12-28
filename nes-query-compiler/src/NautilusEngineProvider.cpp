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

#include <NautilusEngineProvider.hpp>

#include <cstring>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include <Util/DumpMode.hpp>
#include <Util/ExecutionConfiguration.hpp>
#include <nautilus/Engine.hpp>
#include <nautilus/Symbols.hpp>
#include <nautilus/cache/plugin.hpp>
#include <ErrorHandling.hpp>
#include <options.hpp>

namespace NES
{
namespace
{
/// Names the functions of the C library that nautilus replaces by code of its own.
/// Nautilus imports each other function by its address when it links stored code. For these it generates different code, so without a name
/// that holds in each process it would not store any pipeline that uses one of them.
/// std::memmove is missing on purpose: no operator uses it, and on x86-64 glibc has one function for it and std::memcpy, which cannot have
/// two names.
const nautilus::SymbolTable& getNamedFunctions()
{
    static const auto table = []
    {
        nautilus::SymbolTable functions;
        functions.add("memcmp", &std::memcmp);
        functions.add("memcpy", &std::memcpy);
        functions.add("memset", &std::memset);
        return functions;
    }();
    return table;
}
}

NautilusEngineProvider::NautilusEngineProvider(Settings settings) : settings(std::move(settings))
{
}

std::shared_ptr<const nautilus::engine::NautilusEngine>
NautilusEngineProvider::getEngine(const ExecutionConfiguration& executionConfiguration, const DumpMode& dumpMode)
{
    auto options = createOptions(executionConfiguration, dumpMode);

    /// A pipeline that takes over compiled code skips the compilation steps that dump, so dumping needs an engine without a cache.
    const auto isDumping = dumpMode.getDumpOption() != DumpMode::Options::NONE;
    const auto isCompiling = executionConfiguration.getExecutionMode() == ExecutionConfiguration::ExecutionMode::COMPILER;
    if (not settings.cache or isDumping or not isCompiling)
    {
        return std::make_shared<nautilus::engine::NautilusEngine>(options);
    }

    const std::scoped_lock lock(mutex);
    auto& engine = cachingEngines[executionConfiguration.isNautilusInliningEnabled()];
    if (engine == nullptr)
    {
        /// The code of a pipeline contains the addresses of its objects, e.g., operator handlers, and each start of a query creates new ones.
        /// With this option, nautilus links the code again for a pipeline that only differs in addresses.
        options.setOption("engine.cache.relink", true);
        if (not settings.cacheDirectory.empty())
        {
            options.setOption("engine.cache.directory", settings.cacheDirectory);
            /// Also use code that another build of NebulaStream stored. It is found by the traced code itself, and is linked with the
            /// functions of this build. This would only be wrong if builds registered different code generation for a function with nautilus,
            /// which NebulaStream does not do at all.
            options.setOption("engine.cache.acrossBuilds", true);
        }
        auto cachingEngine = std::make_shared<nautilus::engine::NautilusEngine>(nautilus::cache::createCompiler(options), options);
        cachingEngine->setSymbolNamer(getNamedFunctions().namer());
        cachingEngine->setSymbolResolver(getNamedFunctions().resolver());
        engine = std::move(cachingEngine);
    }
    return engine;
}

nautilus::engine::Options
NautilusEngineProvider::createOptions(const ExecutionConfiguration& executionConfiguration, const DumpMode& dumpMode) const
{
    nautilus::engine::Options options;
    /// We disable multithreading in MLIR by default to not interfere with NebulaStream's thread model
    options.setOption("mlir.enableMultithreading", false);
    /// Pinning the backend makes nautilus compile single-tier and synchronously with MLIR. Otherwise nautilus defaults
    /// to its tiered JIT (fast tier-0 backend, MLIR tier-1 promoted on a background thread), whose tier-0 backends are
    /// intentionally not built into our nautilus package and which would also conflict with the thread model above.
    options.setOption("engine.backend", std::string("mlir"));
    switch (executionConfiguration.getExecutionMode())
    {
        case ExecutionConfiguration::ExecutionMode::COMPILER: {
            options.setOption("engine.compilation", true);
            options.setOption("mlir.inline_invoke_calls", executionConfiguration.isNautilusInliningEnabled());
            break;
        }
        case ExecutionConfiguration::ExecutionMode::INTERPRETER: {
            options.setOption("engine.compilation", false);
            break;
        }
        default: {
            INVARIANT(false, "Invalid backend");
        }
    }
    /// See: https://github.com/nebulastream/nautilus/blob/main/docs/options.md
    switch (dumpMode.getDumpOption())
    {
        case DumpMode::Options::NONE:
            options.setOption("dump.all", false);
            options.setOption("dump.console", false);
            options.setOption("dump.file", false);
            break;
        case DumpMode::Options::CONSOLE:
            options.setOption("dump.all", true);
            options.setOption("dump.console", true);
            options.setOption("dump.file", false);
            break;
        case DumpMode::Options::FILE:
            options.setOption("dump.all", true);
            options.setOption("dump.console", false);
            options.setOption("dump.file", true);
            break;
        case DumpMode::Options::FILE_AND_CONSOLE:
            options.setOption("dump.all", true);
            options.setOption("dump.console", true);
            options.setOption("dump.file", true);
            break;
    }
    options.setOption("dump.graph", dumpMode.isDumpGraphEnabled());
    /// perf jitdump records for `perf inject --jit`; this also makes nautilus resolve callee names, unless set below.
    options.setOption("perf", settings.perf);
    /// Resolving the name of every invoked runtime function costs a dladdr lookup (~1 ms each in our binaries), which is about
    /// half of the tracing time (nebulastream/nautilus#491). Callees are bound by address, so names only matter for readable IR
    /// dumps.
    options.setOption("engine.resolveFunctionNames", settings.perf || dumpMode.getDumpOption() != DumpMode::Options::NONE);
    return options;
}

}
