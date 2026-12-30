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

#include <ProcessSource.hpp>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <ctime>
#include <expected>
#include <format>
#include <memory>
#include <optional>
#include <ostream>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <fcntl.h>
#include <poll.h>
#include <spawn.h>
#include <unistd.h>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/Source.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Variant.hpp>
#include <sys/poll.h>
#include <sys/wait.h>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
constexpr auto STOP_POLL_INTERVAL = std::chrono::milliseconds{25};
constexpr auto TERMINATION_GRACE_PERIOD = std::chrono::milliseconds{250};
constexpr auto TERMINATION_POLL_INTERVAL = std::chrono::milliseconds{5};
/// SIGKILL takes effect only when the child leaves uninterruptible sleep (e.g. a hung NFS read). Do not block the stop longer.
constexpr auto KILL_WAIT_PERIOD = std::chrono::milliseconds{1000};
constexpr auto BASH_COMMAND_WRAPPER = "PID=$1; pid=$1; WORKER_PID=$1; SOURCE_ID=$2; INVOCATION=$3; TIMESTAMP_MS=$4; "
                                      "export PID pid WORKER_PID SOURCE_ID INVOCATION TIMESTAMP_MS; "
                                      "__NES_PROCESS_SOURCE_COMMAND=$5; shift 5; eval \"$__NES_PROCESS_SOURCE_COMMAND\"";

int timeoutUntil(const std::chrono::steady_clock::time_point timePoint)
{
    const auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(timePoint - std::chrono::steady_clock::now());
    return static_cast<int>(std::clamp<int64_t>(remaining.count(), 0, STOP_POLL_INTERVAL.count()));
}
}

namespace
{
/// Returns a parser for an interval option. The option name goes into the error message.
auto parsePositiveMilliseconds(const std::string_view optionName)
{
    return [optionName](const ConfigLiteral& literal)
    {
        return tryGetOr<int64_t>(literal, expectedType<uint64_t>())
            .and_then(narrowConfigValue<int64_t, uint64_t>)
            .and_then(
                [optionName](const uint64_t value) -> std::expected<uint64_t, Exception>
                {
                    /// steady_clock counts in nanoseconds. Half its range leaves room to add the interval to now() without overflow.
                    constexpr auto maxInterval
                        = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::duration::max()) / 2;
                    if (value == 0 || value > static_cast<uint64_t>(maxInterval.count()))
                    {
                        return std::unexpected{InvalidConfigParameter(
                            "{} must be a positive number of milliseconds of at most {}, but was {}",
                            optionName,
                            maxInterval.count(),
                            value)};
                    }
                    return value;
                });
    };
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::string> COMMAND{
    Identifier::parse("COMMAND"),
    "The Bash command whose standard output is read.",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<std::string, Exception>
                {
                    if (value.empty())
                    {
                        return std::unexpected{InvalidConfigParameter("COMMAND must not be empty")};
                    }
                    return value;
                });
    }};

const ConfigField<uint64_t> REFRESH_INTERVAL_MS{
    Identifier::parse("REFRESH_INTERVAL_MS"),
    "How often the command is started, in milliseconds.",
    parsePositiveMilliseconds("REFRESH_INTERVAL_MS"),
    uint64_t{1000}};

const ConfigField<uint64_t> FLUSH_INTERVAL_MS{
    Identifier::parse("FLUSH_INTERVAL_MS"),
    "How long to hold a partially filled buffer, in milliseconds.",
    parsePositiveMilliseconds("FLUSH_INTERVAL_MS"),
    uint64_t{100}};

const ConfigField<std::string> IMPLICIT_MESSAGE_DELIMITER{
    Identifier::parse("IMPLICIT_MESSAGE_DELIMITER"),
    "Appended to the output of each invocation that does not already end with it. Set it to the tuple delimiter of the input "
    "formatter. An empty value disables it.",
    std::string{"\n"}};

const ConfigField<bool> FAIL_ON_ERROR{
    Identifier::parse("FAIL_ON_ERROR"),
    "Fail the source if an invocation exits with a non-zero status or is ended by a signal. If false, the source starts "
    "the next invocation as usual.",
    false};
/// NOLINTEND(bugprone-throwing-static-initialization)
}

Schema<QualifiedErasedConfigField, Ordered> ProcessSource::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("PROCESS_SOURCE"), COMMAND, REFRESH_INTERVAL_MS, FLUSH_INTERVAL_MS, IMPLICIT_MESSAGE_DELIMITER, FAIL_ON_ERROR);
}

std::expected<ProcessSourceConfig, Exception> ProcessSourceConfig::fromConfig(const InstantiatedConfig& config)
{
    return ProcessSourceConfig{
        .command = config.get(COMMAND),
        .refreshIntervalMs = config.get(REFRESH_INTERVAL_MS),
        .flushIntervalMs = config.get(FLUSH_INTERVAL_MS),
        .implicitMessageDelimiter = config.get(IMPLICIT_MESSAGE_DELIMITER),
        .failOnError = config.get(FAIL_ON_ERROR)};
}

ProcessSource::ProcessSource(const ProcessSourceConfig& config, const SourceDescriptor& sourceDescriptor)
    : ProcessSource(config, sourceDescriptor.getPhysicalSourceId().getRawValue())
{
}

ProcessSource::ProcessSource(const ProcessSourceConfig& config, const uint64_t sourceId)
    : command(config.command)
    , sourceId(sourceId)
    , refreshInterval(std::chrono::milliseconds{static_cast<int64_t>(config.refreshIntervalMs)})
    , flushInterval(std::chrono::milliseconds{static_cast<int64_t>(config.flushIntervalMs)})
    , implicitMessageDelimiter(config.implicitMessageDelimiter)
    , failOnError(config.failOnError)
{
}

ProcessSource::~ProcessSource()
{
    terminateProcess();
}

void ProcessSource::open(std::shared_ptr<AbstractBufferProvider>)
{
    PRECONDITION(!isOpen, "ProcessSource was opened multiple times");
    isOpen = true;
    nextInvocation = 1;
    nextRefresh = std::chrono::steady_clock::now();
    invocationTail.clear();
    invocationWroteOutput = false;
    pendingBytes.clear();
    NES_DEBUG("Opening ProcessSource with refresh interval {} and flush interval {}", refreshInterval, flushInterval);
}

void ProcessSource::close()
{
    PRECONDITION(isOpen, "ProcessSource was closed multiple times or never opened");
    terminateProcess();
    isOpen = false;
    NES_DEBUG("Closed ProcessSource");
}

void ProcessSource::startProcess()
{
    PRECONDITION(processFinished(), "Cannot start overlapping ProcessSource command invocations");

    const auto workerPid = std::to_string(getpid());
    const auto sourceIdString = std::to_string(sourceId);
    const auto invocation = std::to_string(nextInvocation);
    const auto timestamp = std::to_string(
        std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count());

    std::array<int, 2> pipeFds{};
    if (pipe2(pipeFds.data(), O_CLOEXEC) == -1)
    {
        throw CannotOpenSource("Could not create ProcessSource output pipe: {}", std::strerror(errno));
    }

    /// posix_spawn does not copy the worker's address space, unlike fork. The child gets its own process group so that
    /// close() can terminate the complete Bash pipeline rather than only the shell process. Both pipe ends are O_CLOEXEC,
    /// so the child keeps only the stdout copy made by adddup2.
    std::array argv{
        const_cast<char*>("bash"), /// NOLINT(cppcoreguidelines-pro-type-const-cast) - posix_spawn does not modify argv
        const_cast<char*>("-c"), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(BASH_COMMAND_WRAPPER), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>("nes-process-source"), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(workerPid.c_str()), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(sourceIdString.c_str()), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(invocation.c_str()), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(timestamp.c_str()), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        const_cast<char*>(command.c_str()), /// NOLINT(cppcoreguidelines-pro-type-const-cast)
        static_cast<char*>(nullptr)};
    posix_spawn_file_actions_t fileActions{};
    posix_spawn_file_actions_init(&fileActions);
    posix_spawn_file_actions_adddup2(&fileActions, pipeFds[1], STDOUT_FILENO);
    /// The command must not read the worker's stdin. The embedded REPL reads its statements from there.
    posix_spawn_file_actions_addopen(&fileActions, STDIN_FILENO, "/dev/null", O_RDONLY, 0);
    posix_spawnattr_t attributes{};
    posix_spawnattr_init(&attributes);
    /// The worker blocks SIGINT and SIGTERM in all threads, and a spawned process inherits that mask. Give the child an empty
    /// mask and default dispositions, so that the SIGTERM from terminateProcess reaches the command and its traps run.
    posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETPGROUP | POSIX_SPAWN_SETSIGMASK | POSIX_SPAWN_SETSIGDEF);
    posix_spawnattr_setpgroup(&attributes, 0);
    sigset_t emptyMask{};
    sigemptyset(&emptyMask);
    posix_spawnattr_setsigmask(&attributes, &emptyMask);
    sigset_t defaultSignals{};
    sigemptyset(&defaultSignals);
    sigaddset(&defaultSignals, SIGINT);
    sigaddset(&defaultSignals, SIGTERM);
    sigaddset(&defaultSignals, SIGPIPE);
    posix_spawnattr_setsigdefault(&attributes, &defaultSignals);
    pid_t pid = -1;
    const auto spawnResult = posix_spawn(&pid, "/bin/bash", &fileActions, &attributes, argv.data(), environ);
    posix_spawn_file_actions_destroy(&fileActions);
    posix_spawnattr_destroy(&attributes);
    if (spawnResult != 0)
    {
        ::close(pipeFds[0]);
        ::close(pipeFds[1]);
        throw CannotOpenSource("Could not spawn ProcessSource command: {}", std::strerror(spawnResult));
    }

    ::close(pipeFds[1]);
    const auto flags = fcntl(pipeFds[0], F_GETFL, 0); /// NOLINT(cppcoreguidelines-pro-type-vararg) - POSIX API
    if (flags == -1 || fcntl(pipeFds[0], F_SETFL, flags | O_NONBLOCK) == -1) /// NOLINT(cppcoreguidelines-pro-type-vararg) - POSIX API
    {
        const auto savedErrno = errno;
        ::close(pipeFds[0]);
        kill(-pid, SIGKILL);
        kill(pid, SIGKILL);
        waitpid(pid, nullptr, 0);
        throw CannotOpenSource("Could not configure ProcessSource output pipe: {}", std::strerror(savedErrno));
    }

    childPid = pid;
    processGroupId = pid;
    standardOutputFd = pipeFds[0];
    nextRefresh = std::chrono::steady_clock::now() + refreshInterval;
    NES_TRACE("Started ProcessSource command invocation {} with pid {}", nextInvocation, pid);
    ++nextInvocation;
}

void ProcessSource::reapProcess()
{
    std::optional<std::string> failure;
    if (childPid > 0)
    {
        int status = 0;
        const auto result = waitpid(childPid, &status, WNOHANG);
        if (result == childPid)
        {
            if (WIFEXITED(status) && WEXITSTATUS(status) != 0)
            {
                failure = std::format("ProcessSource command exited with status {}", WEXITSTATUS(status));
            }
            else if (WIFSIGNALED(status))
            {
                failure = std::format("ProcessSource command was ended by signal {}", WTERMSIG(status));
            }
            childPid = -1;
        }
        else if (result == -1 && errno == ECHILD)
        {
            childPid = -1;
        }
        if (childPid < 0 && processGroupId > 0)
        {
            /// The invocation ends with its shell. Stop the programs that it left in the background, so that they cannot
            /// overlap the next invocation or keep worker resources.
            kill(-processGroupId, SIGTERM);
            groupKillDeadline = std::chrono::steady_clock::now() + TERMINATION_GRACE_PERIOD;
        }
    }

    if (childPid < 0 && processGroupId > 0)
    {
        if (kill(-processGroupId, 0) == -1 && errno == ESRCH)
        {
            processGroupId = -1;
        }
        else if (std::chrono::steady_clock::now() >= groupKillDeadline)
        {
            /// A program cannot ignore SIGKILL, so the group has ended after this signal. Do not wait until signal 0 reports
            /// ESRCH: a killed program stays a zombie in the group if its new parent does not reap it, for example in a
            /// container whose first process is not an init process. Signal 0 reports such a group as alive forever.
            kill(-processGroupId, SIGKILL);
            processGroupId = -1;
        }
    }

    if (failure)
    {
        if (failOnError)
        {
            throw CannotReadFromSource("{}", *failure);
        }
        NES_DEBUG("{}", *failure);
    }
}

void ProcessSource::terminateProcess() noexcept
{
    if (standardOutputFd >= 0)
    {
        ::close(standardOutputFd);
        standardOutputFd = -1;
    }

    if (processGroupId > 0)
    {
        if (kill(-processGroupId, SIGTERM) == -1 && errno == ESRCH && childPid > 0)
        {
            kill(childPid, SIGTERM);
        }
    }

    const auto waitForChild = [this](const std::chrono::milliseconds period)
    {
        const auto deadline = std::chrono::steady_clock::now() + period;
        while (childPid > 0 && std::chrono::steady_clock::now() < deadline)
        {
            const auto result = waitpid(childPid, nullptr, WNOHANG);
            if (result == childPid || (result == -1 && errno == ECHILD))
            {
                childPid = -1;
                break;
            }
            std::this_thread::sleep_for(TERMINATION_POLL_INTERVAL);
        }
    };
    waitForChild(TERMINATION_GRACE_PERIOD);

    if (processGroupId > 0)
    {
        kill(-processGroupId, SIGKILL);
    }
    if (childPid > 0)
    {
        kill(childPid, SIGKILL);
        waitForChild(KILL_WAIT_PERIOD);
        if (childPid > 0)
        {
            NES_WARNING(
                "ProcessSource command with pid {} did not exit after SIGKILL. It stays a zombie until the worker exits.", childPid);
            childPid = -1;
        }
    }
    processGroupId = -1;
}

size_t ProcessSource::readAvailable(std::span<std::byte> out)
{
    if (standardOutputFd < 0 || out.empty())
    {
        return 0;
    }

    const auto bytesRead = ::read(standardOutputFd, out.data(), out.size());
    if (bytesRead > 0)
    {
        rememberOutputTail(out.first(static_cast<size_t>(bytesRead)));
        return static_cast<size_t>(bytesRead);
    }
    if (bytesRead == 0)
    {
        ::close(standardOutputFd);
        standardOutputFd = -1;
        finishInvocationOutput();
        reapProcess();
        return 0;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
    {
        return 0;
    }
    throw CannotOpenSource("Could not read ProcessSource command output: {}", std::strerror(errno));
}

void ProcessSource::rememberOutputTail(const std::span<const std::byte> bytes)
{
    invocationWroteOutput = true;
    if (implicitMessageDelimiter.empty())
    {
        return;
    }
    const auto keep = std::min(bytes.size(), implicitMessageDelimiter.size());
    const auto tail = bytes.last(keep);
    invocationTail.append(reinterpret_cast<const char*>(tail.data()), tail.size()); /// NOLINT(cppcoreguidelines-pro-type-reinterpret-cast)
    if (invocationTail.size() > implicitMessageDelimiter.size())
    {
        invocationTail.erase(0, invocationTail.size() - implicitMessageDelimiter.size());
    }
}

void ProcessSource::finishInvocationOutput()
{
    /// Without a delimiter, the last record of this invocation would join the first record of the next one.
    if (invocationWroteOutput && !implicitMessageDelimiter.empty() && !invocationTail.ends_with(implicitMessageDelimiter))
    {
        pendingBytes += implicitMessageDelimiter;
    }
    invocationTail.clear();
    invocationWroteOutput = false;
}

bool ProcessSource::processFinished() const noexcept
{
    return childPid < 0 && standardOutputFd < 0 && processGroupId < 0;
}

Source::FillTupleBufferResult ProcessSource::fillTupleBuffer(TupleBuffer& tupleBuffer, const std::stop_token& stopToken)
{
    auto out = tupleBuffer.getAvailableMemoryArea<std::byte>();
    PRECONDITION(isOpen, "Cannot fill a closed ProcessSource");
    size_t writtenBytes = 0;
    std::optional<std::chrono::steady_clock::time_point> flushDeadline;

    /// Writes pendingBytes before any further command output. Returns true if the buffer is full.
    const auto writePendingBytes = [&]
    {
        if (pendingBytes.empty())
        {
            return false;
        }
        const auto count = std::min(pendingBytes.size(), out.size() - writtenBytes);
        std::memcpy(out.subspan(writtenBytes).data(), pendingBytes.data(), count);
        if (writtenBytes == 0)
        {
            flushDeadline = std::chrono::steady_clock::now() + flushInterval;
        }
        writtenBytes += count;
        pendingBytes.erase(0, count);
        return writtenBytes == out.size();
    };

    while (!stopToken.stop_requested())
    {
        if (writePendingBytes())
        {
            return FillTupleBufferResult::withBytes(writtenBytes);
        }
        reapProcess();
        const auto now = std::chrono::steady_clock::now();
        if (processFinished() && now >= nextRefresh)
        {
            startProcess();
        }

        if (flushDeadline && now >= *flushDeadline)
        {
            return FillTupleBufferResult::withBytes(writtenBytes);
        }

        int timeout = STOP_POLL_INTERVAL.count();
        if (flushDeadline)
        {
            timeout = timeoutUntil(*flushDeadline);
        }
        else if (processFinished())
        {
            timeout = timeoutUntil(nextRefresh);
        }

        if (standardOutputFd < 0)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds{timeout});
            continue;
        }

        pollfd outputPoll{.fd = standardOutputFd, .events = POLLIN, .revents = 0};
        const auto pollResult = poll(&outputPoll, 1, timeout);
        if (pollResult == -1)
        {
            if (errno == EINTR)
            {
                continue;
            }
            throw CannotOpenSource("Could not poll ProcessSource command output: {}", std::strerror(errno));
        }
        if (pollResult == 0)
        {
            continue;
        }

        if ((outputPoll.revents & (POLLIN | POLLHUP)) != 0)
        {
            const auto bytesRead = readAvailable(out.subspan(writtenBytes));
            if (bytesRead > 0)
            {
                if (writtenBytes == 0)
                {
                    flushDeadline = std::chrono::steady_clock::now() + flushInterval;
                }
                writtenBytes += bytesRead;
                if (writtenBytes == out.size())
                {
                    return FillTupleBufferResult::withBytes(writtenBytes);
                }
            }
        }
        if ((outputPoll.revents & (POLLERR | POLLNVAL)) != 0)
        {
            throw CannotOpenSource("ProcessSource command output pipe failed");
        }
    }

    terminateProcess();
    writePendingBytes();
    if (writtenBytes > 0)
    {
        return FillTupleBufferResult::withBytes(writtenBytes);
    }
    return FillTupleBufferResult::eos();
}

std::ostream& ProcessSource::toString(std::ostream& str) const
{
    return str << std::format(
               "ProcessSource(command='{}', refresh_interval={}, flush_interval={}, implicit_message_delimiter='{}', fail_on_error={})",
               command,
               refreshInterval,
               flushInterval,
               implicitMessageDelimiter,
               failOnError);
}

}
