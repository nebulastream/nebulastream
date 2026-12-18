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
#include <Util/Logger/impl/NesLogger.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>
#include <Identifiers/NESStrongTypeFormat.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <spdlog/async.h>
#include <spdlog/common.h>
#include <spdlog/details/periodic_worker.h>
#include <spdlog/logger.h>
#include <spdlog/pattern_formatter.h>
#include <spdlog/sinks/basic_file_sink.h>
#include <spdlog/sinks/rotating_file_sink.h>
#include <spdlog/sinks/stdout_color_sinks.h>
#include <Thread.hpp>

/// Custom formatter flags that render the worker and thread id
class HostFlag final : public spdlog::custom_flag_formatter
{
public:
    void format(const spdlog::details::log_msg&, const std::tm&, spdlog::memory_buf_t& dest) override
    {
        const auto id = NES::Thread::getThisWorkerNodeId().view();
        dest.append(id.data(), id.data() + id.size());
    }

    std::unique_ptr<custom_flag_formatter> clone() const override { return spdlog::details::make_unique<HostFlag>(); }
};

class ThreadNameFlag final : public spdlog::custom_flag_formatter
{
public:
    void format(const spdlog::details::log_msg&, const std::tm&, spdlog::memory_buf_t& dest) override
    {
        const auto& id = NES::Thread::getThisThreadName();
        dest.append(id.data(), id.data() + id.size());
    }

    [[nodiscard]] std::unique_ptr<custom_flag_formatter> clone() const override { return spdlog::details::make_unique<ThreadNameFlag>(); }
};

extern void initialize_logging(std::shared_ptr<spdlog::logger> logger, uint8_t compiledLevel);
extern void change_log_level(uint8_t spdlogLevel);

namespace NES
{

namespace detail
{

static constexpr auto SPDLOG_NES_LOGGER_NAME = "nes_logger";
static constexpr auto DEV_NULL = "/dev/null";
static constexpr auto SPDLOG_PATTERN = "%^[%H:%M:%S.%f] [%L] [%*] [%G] [%&] [%s:%#] [%!] %v%$";

auto toSpdlogLevel(const LogLevel level)
{
    auto spdlogLevel = spdlog::level::info;
    switch (level)
    {
        case LogLevel::LOG_DEBUG: {
            spdlogLevel = spdlog::level::debug;
            break;
        }
        case LogLevel::LOG_INFO: {
            spdlogLevel = spdlog::level::info;
            break;
        }
        case LogLevel::LOG_TRACE: {
            spdlogLevel = spdlog::level::trace;
            break;
        }
        case LogLevel::LOG_WARNING: {
            spdlogLevel = spdlog::level::warn;
            break;
        }
        case LogLevel::LOG_ERROR: {
            spdlogLevel = spdlog::level::err;
            break;
        }
        case LogLevel::LOG_NONE: {
            spdlogLevel = spdlog::level::off;
            break;
        }
        default: {
            break;
        }
    }
    return spdlogLevel;
}

auto createEmptyLogger() -> std::shared_ptr<spdlog::logger>
{
    return std::make_shared<spdlog::logger>("null", std::make_shared<spdlog::sinks::basic_file_sink_st>(DEV_NULL));
}

Logger::Logger(const std::string& logFileName, const LogLevel level, const bool useStdout) : consoleLoggingEnabled(useStdout)
{
    auto spdlogLevel = toSpdlogLevel(level);

    std::vector<spdlog::sink_ptr> sinks;
    if (useStdout)
    {
        auto consoleSink = std::make_shared<spdlog::sinks::stdout_color_sink_mt>();
        consoleSink->set_level(spdlogLevel);
        consoleSink->set_color_mode(spdlog::color_mode::always);

        auto formatter = std::make_unique<spdlog::pattern_formatter>();
        formatter->add_flag<HostFlag>('*');
        formatter->add_flag<ThreadNameFlag>('G');
        formatter->set_pattern(SPDLOG_PATTERN);
        consoleSink->set_formatter(std::move(formatter));
        sinks.push_back(consoleSink);
    }

    static constexpr size_t MAX_LOG_FILE_SIZE_BYTES = 50 * 1024 * 1024;
    static constexpr size_t MAX_ROTATED_LOG_FILES = 3;
    auto fileSink = std::make_shared<spdlog::sinks::rotating_file_sink_mt>(logFileName, MAX_LOG_FILE_SIZE_BYTES, MAX_ROTATED_LOG_FILES);
    fileSink->set_level(spdlogLevel);
    auto formatter = std::make_unique<spdlog::pattern_formatter>();
    formatter->add_flag<HostFlag>('*');
    formatter->add_flag<ThreadNameFlag>('G');
    formatter->set_pattern(SPDLOG_PATTERN);
    fileSink->set_formatter(std::move(formatter));
    sinks.push_back(fileSink);

    impl = std::make_shared<spdlog::logger>(SPDLOG_NES_LOGGER_NAME, sinks.begin(), sinks.end());

    impl->flush_on(spdlog::level::err);

    flusher = std::make_unique<spdlog::details::periodic_worker>([this]() { impl->flush(); }, std::chrono::seconds(1));

    /// Enable rust logger
    initialize_logging(impl, static_cast<uint8_t>(toSpdlogLevel(static_cast<LogLevel>(NES_COMPILE_TIME_LOG_LEVEL))));

    /// The Rust logger must be initialized first, otherwise it does not receive this level.
    changeLogLevel(level);
}

Logger::Logger() : impl(detail::createEmptyLogger())
{
}

Logger::~Logger()
{
    shutdown();
}

/// As we are using the async logger, this flushes async and does not block!
/// shutdown the logger to ensure all msgs are sent before calling e.g. abort()
void Logger::forceFlush()
{
    if (impl)
    {
        for (auto& sink : impl->sinks())
        {
            sink->flush();
        }
        impl->flush();
    }
}

void Logger::shutdown()
{
    bool expected = false;
    if (isShutdown.compare_exchange_strong(expected, true))
    {
        flusher.reset();
        impl.reset();
    }
}

void Logger::changeLogLevel(LogLevel newLevel)
{
    auto spdNewLogLevel = detail::toSpdlogLevel(newLevel);
    for (auto& sink : impl->sinks())
    {
        sink->set_level(spdNewLogLevel);
    }
    impl->set_level(spdNewLogLevel);
    change_log_level(static_cast<uint8_t>(spdNewLogLevel));
    std::swap(newLevel, currentLogLevel);
}

struct LoggerHolder
{
    static std::shared_ptr<Logger> singleton;

    ~LoggerHolder()
    {
        singleton.reset();
        /// Not sure why, but we have to disable the call to spdlog::shutdown() here. Otherwise, the system tests will not shutdown properly.
        /// The actual error happens in std::__hash_table::__deallocate_node() line 1109.
        /// TODO #348: Investigate why the call to spdlog::shutdown() causes the system tests to fail.
        /// spdlog::shutdown();
    }
};

std::shared_ptr<Logger> LoggerHolder::singleton = nullptr;

}

namespace Logger
{

static detail::LoggerHolder
    helper; /// NOLINT(cppcoreguidelines-avoid-non-const-global-variables, misc-use-anonymous-namespace) - required for singleton logger access

void setupLogging(const std::string& logFileName, LogLevel level, bool useStdout)
{
    auto newLogger = std::make_shared<detail::Logger>(logFileName, level, useStdout);
    std::swap(detail::LoggerHolder::singleton, newLogger);
}

std::shared_ptr<detail::Logger> getInstance()
{
    return detail::LoggerHolder::singleton;
}

}

}
