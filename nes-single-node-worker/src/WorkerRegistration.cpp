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

#include <WorkerRegistration.hpp>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <expected>
#include <iostream>
#include <mutex>
#include <optional>
#include <random>
#include <stop_token>
#include <string>
#include <utility>

#include <fmt/format.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/status.h>
#include <magic_enum/magic_enum.hpp>

#include <Identifiers/Identifiers.hpp>
#include <CoordinatorRPCService.grpc.pb.h>
#include <CoordinatorRPCService.pb.h>
#include <SingleNodeWorker.hpp>
#include <StandaloneWorkerConfiguration.hpp>
#include <Version.hpp>

namespace NES
{
namespace WorkerJoin
{
WorkerJoinRequest makeRequest(const RegistrationOptions& options, const std::string& dataAddress, const uint16_t selectedPort)
{
    WorkerJoinRequest request;
    request.set_name(options.workerName.getRawValue());
    request.set_control_addr(formatEndpoint(options.advertisedHost, selectedPort));
    request.set_data_addr(dataAddress);
    request.set_version(versionInfo(SingleNodeWorkerBinaryName).getRawValue());
    if (options.maxOperators)
    {
        request.set_max_operators(*options.maxOperators);
    }
    return request;
}

std::expected<Host, grpc::Status> confirmedName(const WorkerJoinRequest& request, WorkerJoinReply reply)
{
    if (reply.canonical_name() != request.name())
    {
        return std::unexpected{grpc::Status{grpc::INTERNAL, "Coordinator returned a different worker name"}};
    }
    return Host{std::move(*reply.mutable_canonical_name())};
}

RetrySchedule::Clock::duration RetrySchedule::callTimeout(const Clock::time_point now) const
{
    constexpr std::chrono::seconds callLimit{10};
    return std::max(Clock::duration::zero(), std::min(deadline, now + callLimit) - now);
}

std::optional<RetrySchedule::Clock::time_point>
RetrySchedule::retryAt(const grpc::StatusCode code, const Clock::time_point now, std::mt19937& random)
{
    if (code != grpc::UNAVAILABLE and code != grpc::DEADLINE_EXCEEDED)
    {
        return std::nullopt;
    }
    constexpr std::chrono::milliseconds maxBackoff{2000};
    const auto jitter = std::uniform_int_distribution<std::chrono::milliseconds::rep>{-backoff.count() / 5, backoff.count() / 5}(random);
    const auto delay = std::min(backoff + std::chrono::milliseconds{jitter}, maxBackoff);
    backoff = std::min(backoff * 2, maxBackoff);
    return std::min(deadline, now + delay);
}
}

namespace
{
using Clock = WorkerJoin::RetrySchedule::Clock;

std::expected<Host, grpc::Status> join(
    CoordinatorRPCService::StubInterface& coordinator,
    const WorkerJoinRequest& request,
    const Clock::duration attemptTimeout,
    std::stop_token stop)
{
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::floor<std::chrono::system_clock::duration>(attemptTimeout));
    const std::stop_callback cancel{std::move(stop), [&context] { context.TryCancel(); }};
    WorkerJoinReply reply;
    if (auto status = coordinator.WorkerJoin(&context, request, &reply); not status.ok())
    {
        return std::unexpected{std::move(status)};
    }
    return WorkerJoin::confirmedName(request, std::move(reply));
}

void waitBeforeRetry(const std::stop_token& stop, const Clock::time_point until)
{
    std::mutex mutex;
    std::unique_lock lock{mutex};
    std::condition_variable_any wake;
    wake.wait_until(lock, stop, until, [] { return false; });
}
}

std::expected<Host, std::string>
registerWorker(const RegistrationOptions& options, const std::string& dataAddress, const uint16_t selectedPort, const std::stop_token& stop)
{
    const auto target = options.coordinator.value_or(RegistrationOptions::DefaultCoordinator);
    const auto* const hint
        = options.coordinator ? "" : " Using the local default. Start nes-coordinator or set --coordinator=<host>:<port>.";
    const auto failure = fmt::format("Could not register worker '{}' with {}", options.workerName, target);

    /// Reuse the request because the coordinator may have committed the join before the reply was lost.
    const auto request = WorkerJoin::makeRequest(options, dataAddress, selectedPort);
    if (request.control_addr() == dataAddress)
    {
        return std::unexpected{
            fmt::format("{} because control and data_address both use {}. Choose different ports.", failure, dataAddress)};
    }

    WorkerJoin::RetrySchedule schedule{Clock::now()};
    const auto coordinator = CoordinatorRPCService::NewStub(grpc::CreateChannel(target, grpc::InsecureChannelCredentials()));
    std::mt19937 random{std::random_device{}()};
    std::string lastError;
    while (not stop.stop_requested())
    {
        const auto attemptTimeout = schedule.callTimeout(Clock::now());
        if (attemptTimeout == Clock::duration::zero())
        {
            break;
        }
        auto result = join(*coordinator, request, attemptTimeout, stop);
        if (result)
        {
            return std::move(*result);
        }
        const auto& status = result.error();
        const auto code = status.error_code();
        const auto reason = fmt::format("{} ({})", magic_enum::enum_name(code), status.error_message());
        const auto retryAt = schedule.retryAt(code, Clock::now(), random);
        if (not retryAt)
        {
            return std::unexpected{fmt::format("{}: {}.{}", failure, reason, hint)};
        }
        if (lastError.empty())
        {
            std::cerr << fmt::format(
                "{}: {}. Retrying for up to {} seconds.{}\n", failure, reason, WorkerJoin::RetrySchedule::Budget.count(), hint);
        }
        lastError = reason;
        waitBeforeRetry(stop, *retryAt);
    }
    return std::unexpected{fmt::format("{} within {} seconds: {}.{}", failure, WorkerJoin::RetrySchedule::Budget.count(), lastError, hint)};
}
}
