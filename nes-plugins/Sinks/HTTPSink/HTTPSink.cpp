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

#include <HTTPSink.hpp>

#include <cstddef>
#include <cstdint>
#include <expected>
#include <filesystem>
#include <fstream>
#include <optional>
#include <string>
#include <system_error>
#include <unordered_map>
#include <utility>
#include <variant>

#include <curl/curl.h>
#include <curl/easy.h>
#include <fmt/format.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <SinksParsing/BufferIterator.hpp>
#include <Util/Logger/Logger.hpp>
#include <BackpressureChannel.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

std::mutex HTTPSink::executeMutex;

namespace
{
/// A port may arrive as an integer (YAML topologies turn "1433" into one) or as a string (a quoted SQL literal).
std::expected<std::string, Exception> portAsString(const ConfigLiteral& literal)
{
    if (const auto* number = std::get_if<int64_t>(&literal))
    {
        return narrowConfigValue<int64_t, int64_t, 65535, 1>(*number).transform([](int64_t port) { return std::to_string(port); });
    }
    return tryGetOr<std::string>(literal, expectedType<std::string>());
}

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<std::string> IP_ADDRESS{Identifier::parse("IP_ADDRESS"), "Host the payloads are POSTed to", std::string{"localhost"}};
const ConfigField<std::string> PORT{Identifier::parse("PORT"), "Port the payloads are POSTed to", portAsString, std::string{"3000"}};
const ConfigField<std::string> ENDPOINT{Identifier::parse("ENDPOINT"), "URL path the payloads are POSTed to"};
const ConfigField<std::string> LOG_FILE_PATH{Identifier::parse("LOG_FILE_PATH"), "File every payload is appended to before it is sent"};
/// NOLINTEND(bugprone-throwing-static-initialization)
}

Schema<QualifiedErasedConfigField, Ordered> HTTPSink::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("HTTP_SINK"), IP_ADDRESS, PORT, ENDPOINT, LOG_FILE_PATH);
}

std::expected<HTTPSinkConfig, Exception> HTTPSinkConfig::fromConfig(const InstantiatedConfig& config)
{
    return HTTPSinkConfig{
        .ipAddress = config.get(IP_ADDRESS),
        .port = config.get(PORT),
        .endpoint = config.get(ENDPOINT),
        .logFilePath = config.get(LOG_FILE_PATH),
    };
}

HTTPSink::HTTPSink(BackpressureController backpressureController, const HTTPSinkConfig& config, const SinkDescriptor&)
    : Sink(std::move(backpressureController))
    , url(fmt::format("http://{}:{}/{}", config.ipAddress, config.port, config.endpoint))
    , logFilePath(config.logFilePath)
    , curl(nullptr)
{
}

std::ostream& HTTPSink::toString(std::ostream& str) const
{
    str << fmt::format("HTTPSink(url: {}, logFile: {})", url, logFilePath);
    return str;
}

void HTTPSink::start(PipelineExecutionContext&)
{
    NES_DEBUG("Setting up http sink: {}", *this);
    curl = curl_easy_init();
    PRECONDITION(curl, "curl_easy_init failed");

    /// Create parent directories if they don't exist
    const auto logDir = std::filesystem::path(logFilePath).parent_path();
    if (!logDir.empty())
    {
        std::filesystem::create_directories(logDir);
    }

    /// Open log file in append mode so data survives restarts
    logFile.open(logFilePath, std::ios::out | std::ios::app);
    PRECONDITION(logFile.is_open(), "Failed to open log file: {}", logFilePath);
    NES_DEBUG("Opened log file for HTTP sink: {}", logFilePath);

    isOpen = true;
}

void HTTPSink::execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext&)
{
    PRECONDITION(inputTupleBuffer, "Invalid input buffer in HTTPSink.");
    PRECONDITION(isOpen, "Sink was not opened");

    /// Buffer is already formatted by an upstream OutputFormatter operator;
    /// concatenate the raw bytes from each chunk into the HTTP payload.
    std::string payload;
    BufferIterator iterator{inputTupleBuffer};
    for (auto element = iterator.getNextElement(); element.has_value(); element = iterator.getNextElement())
    {
        payload.append(element->buffer.getAvailableMemoryArea<char>().data(), element->contentLength);
    }

    /// Skip empty buffers — nothing to log or send.
    if (payload.empty())
    {
        return;
    }

    /// Log the message to file, then flush immediately so the data is
    /// persisted even if the container crashes right after, and send via
    /// libcurl. The mutex serialises both the file write and the curl
    /// operations: a libcurl easy handle is not safe to use from multiple
    /// threads concurrently, and execute() can be invoked concurrently from
    /// the query engine's worker threads on a shared sink instance — without
    /// the lock around the curl block, one thread's curl_slist_free_all or
    /// stack-resident payload string could be torn down while another
    /// thread's curl_easy_perform is still walking it.
    const std::lock_guard<std::mutex> lock(executeMutex);
    logFile << payload << '\n';
    logFile.flush();

    curl_slist* headers = nullptr;
    /// Set newline delimited json as content type
    headers = curl_slist_append(headers, "Content-Type: application/x-ndjson");

    /// Setup the url, headers and message
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_POST, 1);
    curl_easy_setopt(curl, CURLOPT_POSTFIELDS, payload.c_str());

    /// Send of message and free headers
    curl_easy_perform(curl);
    curl_slist_free_all(headers);
}

void HTTPSink::stop(PipelineExecutionContext&)
{
    NES_DEBUG("Closing http sink.");
    if (logFile.is_open())
    {
        logFile.flush();
        logFile.close();
        NES_DEBUG("Closed log file: {}", logFilePath);
    }
    curl_easy_cleanup(curl);
}

}
