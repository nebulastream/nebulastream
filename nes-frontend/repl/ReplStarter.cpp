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

#include <algorithm>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <sstream>
#include <stop_token>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <unistd.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Configurations/ConfigResolution.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/Signal.hpp>
#include <Util/Strings.hpp>
#include <argparse/argparse.hpp>
#include <cpptrace/from_current.hpp>
#include <cpptrace/utils.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <magic_enum/magic_enum.hpp>
#include <nes-coordinator-bridge/coordinator.h>
#include <rust/cxx.h>
#include <BridgeConfig.hpp>
#include <BridgeError.hpp>
#include <ErrorHandling.hpp>
#include <PlannerBridge.hpp>
#include <QueryOptimizerConfiguration.hpp>
#include <Repl.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <Thread.hpp>
#include <Version.hpp>

namespace
{
enum class OnExitBehavior : uint8_t
{
    WAIT_FOR_QUERY_TERMINATION,
    STOP_QUERIES,
    DO_NOTHING,
};

class SignalHandler
{
    /// NOLINTNEXTLINE(bugprone-throwing-static-initialization) std::stop_source only throws on allocation failure
    static inline std::stop_source signalSource;

public:
    static void setup()
    {
        if (const auto previousHandler = std::signal(SIGTERM, [](int) { [[maybe_unused]] auto dontCare = signalSource.request_stop(); });
            previousHandler == SIG_ERR)
        {
            NES_WARNING("Could not install signal handler for SIGTERM. Repl might not respond to termination signals.");
        }
        else
        {
            INVARIANT(
                previousHandler == nullptr,
                "The SignalHandler does not restore the pre existing signal handler and thus it expects no handler to exist");
        }
    }

    static std::stop_token terminationToken() { return signalSource.get_token(); }
};

/// A wait on the coordinator blocks the calling thread, so a second thread polls for a termination signal and cancels the wait.
/// The polling ends when this object is destroyed.
class CancelWaitsOnTermination
{
public:
    explicit CancelWaitsOnTermination(const NES::Bridge::Coordinator& coordinator)
        : watcher{[this, &coordinator](const std::stop_token& waitEnded)
                  {
                      while (not waitEnded.stop_requested() and not exitToken.stop_requested())
                      {
                          constexpr std::chrono::milliseconds pollInterval{50};
                          std::this_thread::sleep_for(pollInterval);
                      }
                      if (exitToken.stop_requested())
                      {
                          coordinator.cancel_waits();
                      }
                  }}
    {
    }

    /// NOLINTNEXTLINE(bugprone-exception-escape) only the log line can throw, and the REPL is exiting at that point
    ~CancelWaitsOnTermination()
    {
        watcher.request_stop();
        if (exitToken.stop_requested())
        {
            NES_WARNING("Termination signal received; aborting on-exit wait");
        }
    }

    CancelWaitsOnTermination(const CancelWaitsOnTermination&) = delete;
    CancelWaitsOnTermination(CancelWaitsOnTermination&&) = delete;
    CancelWaitsOnTermination& operator=(const CancelWaitsOnTermination&) = delete;
    CancelWaitsOnTermination& operator=(CancelWaitsOnTermination&&) = delete;

private:
    std::stop_token exitToken = SignalHandler::terminationToken();
    std::jthread watcher;
};
}

int main(const int argc, char** argv)
{
    if (NES::hasVersionFlag(argc, argv))
    {
#ifdef EMBED_ENGINE
        NES::printVersion("nes-repl-embedded");
#else
        NES::printVersion("nes-repl");
#endif
        return 0;
    }
    CPPTRACE_TRY
    {
        NES::setupSignalHandlers();
        NES::loadBuiltinPlugins();
        const bool interactiveMode
            = static_cast<int>(cpptrace::isatty(STDIN_FILENO)) != 0 and static_cast<int>(cpptrace::isatty(STDOUT_FILENO)) != 0;

        NES::Thread::initializeThread(NES::Host("nes-repl"), "main");
        NES::Logger::setupLogging("nes-repl.log", NES::LogLevel::LOG_ERROR, false);
        SignalHandler::setup();

        using argparse::ArgumentParser;
        ArgumentParser program("nes-repl");
        program.add_argument("-d", "--debug").flag().help("Dump the query plan and enable debug logging");

        program.add_argument("--on-exit")
            .choices(
                magic_enum::enum_name(OnExitBehavior::WAIT_FOR_QUERY_TERMINATION),
                magic_enum::enum_name(OnExitBehavior::STOP_QUERIES),
                magic_enum::enum_name(OnExitBehavior::DO_NOTHING))
            .default_value(std::string(magic_enum::enum_name(OnExitBehavior::DO_NOTHING)))
            .help(
                fmt::format(
                    "on exit behavior: [{}]",
                    fmt::join(
                        std::views::transform(
                            magic_enum::enum_values<OnExitBehavior>(),
                            [](const auto& exitBehavior) { return magic_enum::enum_name(exitBehavior); }),
                        ", ")));

        program.add_argument("-e", "--error-behaviour")
            .choices("FAIL_FAST", "RECOVER", "CONTINUE_AND_FAIL")
            .help(
                "Fail and return non-zero exit code on first error, ignore error and continue, or continue and return non-zero exit code");
        program.add_argument("-f").default_value("TEXT").choices("TEXT", "JSON").help("Output format");
        program.add_argument("--persistent").flag().help("Keep the catalog in the user's state directory between sessions");
#ifdef EMBED_ENGINE
        const auto declaredConfig = NES::createConfigSchema(
            NES::SingleNodeWorkerConfiguration::getConfigSchema(), NES::QueryOptimizerConfiguration::getConfigSchema());
#else
        const auto declaredConfig = NES::QueryOptimizerConfiguration::getConfigSchema();
#endif
        /// Worker/optimizer config in one schema: the frontend optimizer config
        /// (optimizer.*) and, with the embedded engine, the worker subtree.
        program.add_argument("-w", "--workerConfig")
            .help(
                "worker/optimizer config file (.yaml) with fully qualified keys (worker.*, optimizer.*, ...); must be disjoint from "
                "the config options after `--`");
        program.add_argument("--")
            .help(
                "worker/optimizer config arguments, e.g., `-- --optimizer.join_strategy=HASH_JOIN "
                "--worker.query_engine.number_of_worker_threads=10` (worker options require the embedded engine)")
            .default_value(std::vector<std::string>{})
            .remaining();
        {
            std::ostringstream workerOptimizerConfigHelp;
            NES::generateHelp(workerOptimizerConfigHelp, declaredConfig);
            program.add_epilog("worker/optimizer config options (pass after --):\n" + workerOptimizerConfigHelp.str());
        }

        try
        {
            program.parse_args(argc, argv);
        }
        catch (const std::exception& e)
        {
            std::cerr << e.what() << "\n";
            std::cerr << program;
            return 1;
        }

        if (program.get<bool>("-d"))
        {
            NES::Logger::getInstance()->changeLogLevel(NES::LogLevel::LOG_DEBUG);
        }

        /// Output format is fixed for the whole session. argparse defaults -f to TEXT and
        /// restricts it to TEXT or JSON, so JSON output happens only when explicitly requested.
        const bool jsonOutput = program.get<std::string>("-f") == "JSON";


        const NES::ErrorBehaviour errorBehaviour = [&]
        {
            if (program.is_used("-e"))
            {
                return magic_enum::enum_cast<NES::ErrorBehaviour>(program.get<std::string>("-e")).value();
            }
            if (interactiveMode)
            {
                return NES::ErrorBehaviour::RECOVER;
            }
            return NES::ErrorBehaviour::FAIL_FAST;
        }();

        auto workerOptimizerLiterals = NES::parseCommandLineConfig(program.get<std::vector<std::string>>("--"));
        if (program.is_used("-w"))
        {
            /// The file and the `--` arguments are both run configuration: they must be
            /// disjoint, regardless of whether the values agree.
            try
            {
                auto [literals, overwrites] = NES::mergeConfigLayers(
                    {NES::ConfigLayer{
                         .name = "config file", .literals = NES::flattenYAMLConfig(std::filesystem::path{program.get<std::string>("-w")})},
                     NES::ConfigLayer{.name = "command line", .literals = std::move(workerOptimizerLiterals)}});
                if (!overwrites.empty())
                {
                    throw NES::InvalidConfigParameter(
                        "The config file and the command line options must not both set the same option, but both set: {}",
                        fmt::join(
                            overwrites
                                | std::views::transform([](const auto& overwrite)
                                                        { return NES::toLowerCase(fmt::format("{}", overwrite.name)); }),
                            ", "));
                }
                workerOptimizerLiterals = std::move(literals);
            }
            catch (const NES::Exception& e)
            {
                std::cerr << e.what() << '\n';
                return 1;
            }
        }
        const auto resolvedConfig = NES::toExpected(NES::resolveConfigFullyQualified(workerOptimizerLiterals, declaredConfig));
        if (!resolvedConfig)
        {
            throw NES::InvalidConfigParameter("{}", resolvedConfig.error());
        }

        const NES::InstantiatedConfig config{*resolvedConfig};
#ifdef EMBED_ENGINE
        constexpr auto workerMode = NES::Bridge::WorkerMode::Embedded;
        const auto workerConfig = NES::SingleNodeWorkerConfiguration::fromConfig(config);
        const auto grpcPort
            = NES::from_chars_with_exception<uint16_t>(workerConfig.grpcAddressUri.substr(workerConfig.grpcAddressUri.rfind(':') + 1));
        /// Port zero requests an OS-assigned port. The in-process worker has no gRPC listener.
        const NES::Host embeddedHost{grpcPort == 0 ? std::string{NES::Bridge::embeddedDefaultHost} : fmt::format("localhost:{}", grpcPort)};
        const std::optional<NES::Host> defaultConnectorHost{embeddedHost};
#else
        constexpr auto workerMode = NES::Bridge::WorkerMode::Remote;
        const std::optional<NES::Host> defaultConnectorHost;
#endif
        const auto backend = program.get<bool>("--persistent") ? NES::Bridge::CatalogBackend::Sqlite : NES::Bridge::CatalogBackend::Memory;
        auto coordinator = NES::Bridge::start_coordinator(
            backend,
            workerMode,
            std::make_unique<NES::Bridge::PlannerBridge>(NES::QueryOptimizerConfiguration::fromConfig(config), defaultConnectorHost));

#ifdef EMBED_ENGINE
        /// The coordinator can only place fragments on a worker that the catalog lists.
        /// The embedded worker is registered at the default host, so a statement without a HOST clause is placed on it.
        /// A persistent catalog already lists it from an earlier start.
        const auto workerLiterals = NES::Bridge::splitOptimizerConfig(workerOptimizerLiterals).worker;
        /// The catalog requires distinct host and data addresses.
        std::vector<std::string> embeddedWorkerOptions{grpcPort == 9090 ? "'localhost:9091' AS DATA" : "'localhost:9090' AS DATA"};
        std::ranges::transform(workerLiterals, std::back_inserter(embeddedWorkerOptions), NES::Bridge::literalToSql);
        const auto embeddedWorkerStatement
            = fmt::format("CREATE WORKER IF NOT EXISTS '{}' SET ({})", embeddedHost.getRawValue(), fmt::join(embeddedWorkerOptions, ", "));
        NES::Bridge::throwIfError(
            coordinator->submit(rust::Str{embeddedWorkerStatement}, NES::Bridge::WaitMode::None, 0, jsonOutput).error);
#endif

        const NES::Repl replClient(*coordinator, errorBehaviour, jsonOutput, interactiveMode, SignalHandler::terminationToken());
        replClient.run();

        bool hasError = false;
        /// NOLINTNEXTLINE(bugprone-unchecked-optional-access) validated by argparse .choices()
        switch (magic_enum::enum_cast<OnExitBehavior>(program.get<std::string>("--on-exit")).value())
        {
            case OnExitBehavior::STOP_QUERIES: {
                /// The controller runs in this process, so exiting now would leave the queries running on their workers.
                if (const auto stopped = coordinator->submit(rust::Str{"STOP QUERY ALL"}, NES::Bridge::WaitMode::None, 0, jsonOutput);
                    not NES::Bridge::isOk(stopped.error))
                {
                    NES_ERROR("Could not stop the queries: {}", std::string{stopped.error.msg});
                    hasError = true;
                }
                [[fallthrough]];
            }
            case OnExitBehavior::WAIT_FOR_QUERY_TERMINATION: {
                const CancelWaitsOnTermination cancelOnTermination{*coordinator};
                coordinator->await_queries();
                break;
            }
            case OnExitBehavior::DO_NOTHING: {
                if (const auto created = replClient.getCreatedQueries(); not created.empty())
                {
                    constexpr std::chrono::milliseconds startTimeout{15000};
                    const CancelWaitsOnTermination cancelOnTermination{*coordinator};
                    if (const auto error = coordinator->await_running({created.data(), created.size()}, startTimeout.count());
                        not NES::Bridge::isOk(error))
                    {
                        NES_ERROR("Not every query started: {}", std::string{error.msg});
                        hasError = true;
                    }
                }
                break;
            }
        }
        return hasError ? 1 : 0;
    }
    CPPTRACE_CATCH(...)
    {
        NES::tryLogCurrentException();
        return NES::getCurrentErrorCode();
    }
}
