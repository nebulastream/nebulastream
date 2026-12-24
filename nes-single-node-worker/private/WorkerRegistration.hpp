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

#include <chrono>
#include <cstdint>
#include <expected>
#include <optional>
#include <random>
#include <stop_token>
#include <string>

#include <grpcpp/support/status.h>

#include <Identifiers/Identifiers.hpp>
#include <CoordinatorRPCService.pb.h>

namespace NES
{
struct RegistrationOptions;

[[nodiscard]] std::expected<Host, std::string>
registerWorker(const RegistrationOptions& options, const std::string& dataAddress, uint16_t selectedPort, const std::stop_token& stop);

namespace WorkerJoin
{
WorkerJoinRequest makeRequest(const RegistrationOptions& options, const std::string& dataAddress, uint16_t selectedPort);
std::expected<Host, grpc::Status> confirmedName(const WorkerJoinRequest& request, WorkerJoinReply reply);

class RetrySchedule
{
public:
    using Clock = std::chrono::steady_clock;
    static constexpr std::chrono::seconds Budget{60};

    explicit RetrySchedule(const Clock::time_point start) : deadline{start + Budget} { }

    [[nodiscard]] Clock::duration callTimeout(Clock::time_point now) const;
    [[nodiscard]] std::optional<Clock::time_point> retryAt(grpc::StatusCode code, Clock::time_point now, std::mt19937& random);

private:
    static constexpr std::chrono::milliseconds InitialBackoff{100};
    Clock::time_point deadline;
    std::chrono::milliseconds backoff{InitialBackoff};
};
}
}
