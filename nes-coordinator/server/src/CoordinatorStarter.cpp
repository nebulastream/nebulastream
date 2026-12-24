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

#include <cpptrace/from_current.hpp> /// NOLINT(misc-include-cleaner) The macros need the types declared here.
#include <cpptrace/from_current_macros.hpp>

#include <Plugins/BuiltinPlugins.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <ErrorHandling.hpp>
#include <Version.hpp>

extern "C" int coordinator_main();

/// The Rust side parses the arguments, so it calls back here once it has parsed the debug flag.
extern "C" void coordinator_enable_debug_logging()
{
    NES::Logger::getInstance()->changeLogLevel(NES::LogLevel::LOG_DEBUG);
}

int main(const int argc, char** argv)
{
    if (NES::hasVersionFlag(argc, argv))
    {
        NES::printVersion("nes-coordinator");
        return 0;
    }
    CPPTRACE_TRY
    {
        /// Setting up the logger also installs the subscriber that forwards the log events of the Rust code to it.
        /// The Rust side must not install another one, because tracing accepts only one global subscriber.
        NES::Logger::setupLogging("nes-coordinator.log", NES::LogLevel::LOG_ERROR);
        NES::loadBuiltinPlugins();
        return coordinator_main();
    }
    CPPTRACE_CATCH(...)
    {
        NES::tryLogCurrentException();
        return NES::getCurrentErrorCode();
    }
}
