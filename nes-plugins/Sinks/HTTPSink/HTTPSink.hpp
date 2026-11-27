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

#include <cstddef>
#include <cstdint>
#include <expected>
#include <fstream>
#include <mutex>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <curl/curl.h>

#include <folly/Synchronized.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Sinks/Sink.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <BackpressureChannel.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

struct HTTPSinkConfig
{
    std::string ipAddress;
    std::string port;
    std::string endpoint;
    /// Every payload is also appended to this file before it is sent.
    std::string logFilePath;

    static std::expected<HTTPSinkConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

/// Sink that sends off newline delimited json tuples to an HTTP endpoint at a certain port of an ip-address via POST.
/// Currently, does not wait for any response, just sends and continues.
/// Should probably use HTTPS at some point
class HTTPSink final : public Sink
{
public:
    static constexpr std::string_view NAME = "HTTP";
    HTTPSink(BackpressureController backpressureController, const HTTPSinkConfig& config, const SinkDescriptor& sinkDescriptor);
    ~HTTPSink() override = default;

    HTTPSink(const HTTPSink&) = delete;
    HTTPSink& operator=(const HTTPSink&) = delete;
    HTTPSink(HTTPSink&&) = delete;
    HTTPSink& operator=(HTTPSink&&) = delete;

    void start(PipelineExecutionContext& pipelineExecutionContext) override;
    void execute(const TupleBuffer& inputTupleBuffer, PipelineExecutionContext& pipelineExecutionContext) override;
    void stop(PipelineExecutionContext& pipelineExecutionContext) override;

    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

protected:
    std::ostream& toString(std::ostream& str) const override;


private:
    std::string url;
    std::string logFilePath;
    CURL* curl;
    bool isOpen = false;
    std::ofstream logFile;

    /// Serialises execute() across all HTTPSink instances. Two reasons it
    /// has to be process-wide rather than per-instance:
    ///  1. Multiple sinks (different queries) may share the same log file —
    ///     concurrent writes would interleave and corrupt lines.
    ///  2. A libcurl easy handle is not safe to use from multiple threads
    ///     concurrently. Even though each HTTPSink instance owns its own
    ///     handle, the query engine can dispatch buffers to a single sink
    ///     instance from any worker thread. Without the lock, one thread's
    ///     curl_slist_free_all or stack-resident payload string could be
    ///     torn down while another thread's curl_easy_perform is still
    ///     reading it (segfault in Curl_checkheaders / Curl_http).
    static std::mutex executeMutex;
};


}

FMT_OSTREAM(NES::HTTPSink);
