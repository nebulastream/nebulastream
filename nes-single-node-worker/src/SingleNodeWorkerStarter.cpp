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

#include <cstdint>
#include <cstdlib>
#include <exception>
#include <filesystem>
#include <iostream>
#include <ranges>
#include <sstream>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>
#include <pthread.h>
/// The POSIX signal APIs used below are not provided by the C++ <csignal> header.
/// NOLINTNEXTLINE(modernize-deprecated-headers)
#include <signal.h>

#include <argparse/argparse.hpp>
#include <cpptrace/from_current.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <grpcpp/health_check_service_interface.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server.h>
#include <grpcpp/server_builder.h>
#include <grpcpp/server_context.h>
#include <magic_enum/magic_enum.hpp>
#include <scope_guard.hpp>

#include <Configurations/ConfigParsing.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Util/Files.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/Signal.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <GrpcService.hpp>
#include <SingleNodeWorker.hpp>
#include <StandaloneWorkerConfiguration.hpp>
#include <Thread.hpp>
#include <Version.hpp>
#include <WorkerRegistration.hpp>

namespace
{

/// gRPC owns its handler threads, so they never pass through NES::Thread's constructor. Labels the handler thread before
/// each request, so that everything it logs carries the worker's host and a thread name.
class HandlerThreadLabeller final : public grpc::Server::GlobalCallbacks
{
    NES::Host workerHost;

public:
    explicit HandlerThreadLabeller(NES::Host workerHost) : workerHost(std::move(workerHost)) { }

    void PreSynchronousRequest(grpc::ServerContext*) override { NES::Thread::initializeThread(workerHost, "grpc"); }

    void PostSynchronousRequest(grpc::ServerContext*) override { }
};

class Termination
{
    static constexpr int SIGNAL_EXIT_CODE_OFFSET = 128;
    std::stop_source source;
    int signalExitCode = 0;

public:
    void request(const int signal)
    {
        signalExitCode = signal + SIGNAL_EXIT_CODE_OFFSET;
        source.request_stop();
    }

    [[nodiscard]] std::stop_token token() const { return source.get_token(); }

    [[nodiscard]] int exitCode() const { return source.stop_requested() ? signalExitCode : 0; }
};

/// Block termination signals before any worker threads are created. All subsequently created threads inherit this mask, allowing
/// a dedicated thread to synchronously wait for the signals without doing non-async-signal-safe work in a signal handler.
/// sigset_t is provided by <signal.h>, but clang-tidy's include-cleaner does not recognize the indirect platform typedef.
/// NOLINTNEXTLINE(misc-include-cleaner)
bool blockTerminationSignals(sigset_t& terminationSignals)
{
    sigemptyset(&terminationSignals);
    sigaddset(&terminationSignals, SIGINT);
    sigaddset(&terminationSignals, SIGTERM);
    return pthread_sigmask(SIG_BLOCK, &terminationSignals, nullptr) == 0;
}

/// Waits from the start of the process and can terminate even if the GRPC server is not running yet
NES::Thread terminationThread(const sigset_t& terminationSignals, Termination& termination)
{
    return {
        "shutdown-hook",
        [terminationSignals, &termination](const std::stop_token& stopToken)
        {
            /// Wake sigwait with a thread-directed signal when the thread is asked to stop during a clean shutdown.
            const std::stop_callback stopCallback{
                stopToken,
                [waitingThread = pthread_self()]
                {
                    if (const auto error = pthread_kill(waitingThread, SIGINT); error != 0)
                    {
                        NES_ERROR("Failed to wake the termination thread: {} ({})", NES::getErrorMessage(error), error);
                    }
                }};

            int signal{};
            if (const auto error = sigwait(&terminationSignals, &signal); error != 0)
            {
                NES_ERROR("Failed to wait for a termination signal: {} ({})", NES::getErrorMessage(error), error);
                return;
            }
            if (stopToken.stop_requested())
            {
                return;
            }
            NES_INFO("Received signal {}. Shutting down.", signal);
            termination.request(signal);
        }};
}

int runWorker(const NES::StandaloneWorkerConfiguration& resolved, const Termination& termination)
{
    const auto& [configuration, registration] = resolved;
    const NES::Host workerHost{configuration.dataAddress};
    NES::Thread::initializeThread(workerHost, "main");
    /// gRPC allows one callback installation per process and requires the callbacks to outlive every server.
    HandlerThreadLabeller labeller{workerHost};
    grpc::Server::SetGlobalCallbacks(&labeller);
    NES::GRPCServer workerService{NES::SingleNodeWorker{configuration, workerHost}, registration.has_value()};

    grpc::ServerBuilder builder;
    builder.SetMaxMessageSize(-1);
    int selectedPort = 0;
    builder.AddListeningPort(configuration.grpcAddressUri, grpc::InsecureServerCredentials(), &selectedPort);
    builder.RegisterService(&workerService);
    grpc::EnableDefaultHealthCheckService(true);

    const auto server = builder.BuildAndStart();
    if (!server)
    {
        NES_ERROR("Failed to start GRPC Server. Stopping worker...");
        return 1;
    }

    const auto stop = termination.token();
    const std::stop_callback shutdown{
        stop,
        [&server]
        {
            /// Report NOT_SERVING before shutdown so health probes stop routing to this worker.
            if (auto* const healthService = server->GetHealthCheckService())
            {
                healthService->Shutdown();
            }
            server->Shutdown();
        }};
    if (stop.stop_requested())
    {
        return termination.exitCode();
    }
    NES_INFO("Server listening on port {} (configured address: {})", selectedPort, configuration.grpcAddressUri);
    if (registration)
    {
        if (selectedPort == 0 or not std::in_range<uint16_t>(selectedPort))
        {
            std::cerr << "Cannot register worker. gRPC returned invalid listener port " << selectedPort << '\n';
            return 1;
        }
        auto result = NES::registerWorker(*registration, configuration.dataAddress, static_cast<uint16_t>(selectedPort), stop);
        if (stop.stop_requested())
        {
            return termination.exitCode();
        }
        if (not result)
        {
            std::cerr << result.error() << '\n';
            return 1;
        }
        NES_INFO("Registered worker {}", *result);
        workerService.completeRegistration(std::move(*result));
    }
    server->Wait();
    if (stop.stop_requested())
    {
        return termination.exitCode();
    }
    NES_INFO("GRPC Server was shutdown. Terminating the SingleNodeWorker");
    return 0;
}
}

int main(const int argc, const char* argv[])
{
    if (NES::hasVersionFlag(argc, argv))
    {
        NES::printVersion(NES::SingleNodeWorkerBinaryName);
        return 0;
    }
    NES::setupSignalHandlers();
    sigset_t terminationSignals{};
    if (!blockTerminationSignals(terminationSignals))
    {
        return 1;
    }
    /// Configuration is not parsed yet; start at the most verbose level so config warnings and errors reach the log file.
    static constexpr auto CompiledLogLevel = static_cast<NES::LogLevel>(NES_COMPILE_TIME_LOG_LEVEL);
    NES::Logger::setupLogging("singleNodeWorker.log", CompiledLogLevel);
    const auto flushLogs = scope_guard::make_scope_exit(
        []
        {
            if (const auto logger = NES::Logger::getInstance())
            {
                logger->forceFlush();
            }
        });

    /// Register termination handler right now so that the process can be terminated before the rest of the system has started up.
    Termination termination;
    const auto terminationHandler = terminationThread(terminationSignals, termination);

    CPPTRACE_TRY
    {
        /// Register built-in plugins before any registry lookup.
        NES::loadBuiltinPlugins();

        argparse::ArgumentParser program("nes-single-node-worker");
        program.add_argument("-w", "--workerConfig")
            .help("worker config file (.yaml) with fully qualified keys; must be disjoint from the config options after `--`");
        program.add_argument("--")
            .help("worker config options, e.g. `-- --grpc=[::]:8080 --worker.query_engine.number_of_worker_threads=4`")
            .default_value(std::vector<std::string>{})
            .remaining();
        {
            std::ostringstream configOptionsHelp;
            NES::generateHelp(configOptionsHelp, NES::StandaloneWorkerConfiguration::getConfigSchema());
            program.add_epilog("worker config options (pass after --):\n" + configOptionsHelp.str());
        }
        try
        {
            program.parse_args(argc, argv);
        }
        catch (const std::exception& e)
        {
            std::cerr << e.what() << '\n' << program;
            return 1;
        }

        auto passedConfig = NES::parseCommandLineConfig(program.get<std::vector<std::string>>("--"));
        if (program.is_used("-w"))
        {
            /// The config file and the `--` arguments are both run configuration: they must be
            /// disjoint, regardless of whether the values agree.
            auto merged = NES::mergeConfigLayers(
                {NES::ConfigLayer{
                     .name = "config file", .literals = NES::flattenYAMLConfig(std::filesystem::path{program.get<std::string>("-w")})},
                 NES::ConfigLayer{.name = "command line", .literals = std::move(passedConfig)}});
            if (!merged.overwrites.empty())
            {
                throw NES::InvalidConfigParameter(
                    "The config file and the command line options must not both set the same option, but both set: {}",
                    fmt::join(
                        merged.overwrites
                            | std::views::transform([](const auto& overwrite)
                                                    { return NES::toLowerCase(fmt::format("{}", overwrite.name)); }),
                        ", "));
            }
            passedConfig = std::move(merged.literals);
        }
        const auto resolvedConfiguration = NES::resolveConfiguration<NES::StandaloneWorkerConfiguration>(passedConfig);
        if (!resolvedConfiguration.has_value())
        {
            throw NES::InvalidConfigParameter("{}", resolvedConfiguration.error());
        }
        NES_INFO(
            "Loaded configuration:\n{}", NES::formatEffectiveConfig(passedConfig, NES::StandaloneWorkerConfiguration::getConfigSchema()));
        auto logLevel = resolvedConfiguration->worker.logLevel;
        if (logLevel > CompiledLogLevel)
        {
            /// Written to stderr because the warning level itself may be compiled out.
            std::cerr << "Log level " << magic_enum::enum_name(logLevel) << " is not enabled in this build, using "
                      << magic_enum::enum_name(CompiledLogLevel) << " instead.\n";
            logLevel = CompiledLogLevel;
        }
        /// Changing the level in place keeps the logger object the Rust network layer is bound to.
        NES::Logger::getInstance()->changeLogLevel(logLevel);
        return runWorker(*resolvedConfiguration, termination);
    }
    CPPTRACE_CATCH(...)
    {
        NES::tryLogCurrentException();
        return NES::getCurrentErrorCode();
    }
}
