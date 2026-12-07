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

#include <QueryManager/GRPCQuerySubmissionBackend.hpp>

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Plans/LogicalPlan.hpp>
#include <QueryManager/QueryManager.hpp>
#include <Runtime/Execution/QueryStatus.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Util/Logger/Logger.hpp>
#include <google/protobuf/empty.pb.h>
#include <grpcpp/client_context.h>
#include <grpcpp/create_channel.h> /// Both are needed, clang-tidy complains otherwise
#include <grpcpp/security/credentials.h>
#include <grpcpp/support/status.h>
#include <magic_enum/magic_enum.hpp>
#include <ErrorHandling.hpp>
#include <QueryId.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorkerRPCService.grpc.pb.h>
#include <SingleNodeWorkerRPCService.pb.h>
#include <WorkerStatus.hpp>

namespace NES
{
GRPCQuerySubmissionBackend::GRPCQuerySubmissionBackend(WorkerConfig config)
    : stub{WorkerRPCService::NewStub(grpc::CreateChannel(config.host.getRawValue(), grpc::InsecureChannelCredentials()))}
    , workerConfig{std::move(config)}
{
    if (workerConfig.config.isExplicitlySet())
    {
        NES_WARNING(
            "Topology specifies a non-default configuration for remote worker {}. "
            "This configuration is ignored for remote workers and might not match the actual worker configuration.",
            workerConfig.host);
    }
}

std::expected<QueryId, Exception> GRPCQuerySubmissionBackend::start(LogicalPlan localPlan)
{
    grpc::ClientContext context;
    StartQueryReply reply;
    StartQueryRequest request;
    request.mutable_queryplan()->CopyFrom(QueryPlanSerializationUtil::serializeQueryPlan(localPlan));
    const auto status = stub->StartQuery(&context, request, &reply);
    if (status.ok())
    {
        NES_DEBUG("Starting local query {} on node {} was successful.", localPlan.getQueryId(), workerConfig.host);
        /// The worker returns its assigned LocalQueryId, but we need to return the full QueryId
        /// which includes the DistributedQueryId from the plan
        auto workerQueryId = QueryPlanSerializationUtil::deserializeQueryId(reply.queryid());
        if (localPlan.getQueryId().isDistributed())
        {
            return QueryId::create(
                workerQueryId.getLocalQueryId(), localPlan.getQueryId().getDistributedQueryId(), localPlan.getQueryId().getEpoch());
        }
        return workerQueryId;
    }
    return std::unexpected{QueryStartFailed(
        "Status: {}\nMessage: {}\nDetail: {}", magic_enum::enum_name(status.error_code()), status.error_message(), status.error_details())};
}

std::expected<LocalQueryStatusSnapshot, Exception> GRPCQuerySubmissionBackend::status(QueryId queryId) const
{
    grpc::ClientContext context;
    QueryStatusRequest request;
    *request.mutable_queryid() = QueryPlanSerializationUtil::serializeQueryId(queryId);
    QueryStatusReply response;

    if (const auto status = stub->RequestQueryStatus(&context, request, &response); status.ok())
    {
        //NES_DEBUG("Status of query {} on node {} was successful.", queryId, workerConfig.host);
    }
    else
    {
        if (status.error_code() == grpc::StatusCode::NOT_FOUND)
        {
            /// separate exception so that the embedded worker query manager can give back the same exception
            return std::unexpected{QueryNotFound("{}", queryId)};
        }
        return std::unexpected{QueryStatusFailed(
            "Could not request status for query {}.\nStatus: {}\nMessage: {}\nDetail: {}",
            queryId,
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }

    QueryMetrics metrics;
    if (response.metrics().has_startunixtimeinms())
    {
        const std::chrono::system_clock::time_point startTimePoint(std::chrono::milliseconds(response.metrics().startunixtimeinms()));
        metrics.start = startTimePoint;
    }
    if (response.metrics().has_runningunixtimeinms())
    {
        const std::chrono::system_clock::time_point runningTimePoint(std::chrono::milliseconds(response.metrics().runningunixtimeinms()));
        metrics.running = runningTimePoint;
    }
    if (response.metrics().has_stopunixtimeinms())
    {
        const std::chrono::system_clock::time_point stopTimePoint(std::chrono::milliseconds(response.metrics().stopunixtimeinms()));
        metrics.stop = stopTimePoint;
    }

    if (response.metrics().has_error())
    {
        const auto& runError = response.metrics().error();
        const Exception exception(runError.message(), runError.code());
        metrics.error = exception;
    }

    auto state = magic_enum::enum_cast<QueryStatus>(static_cast<uint8_t>(response.state()));
    if (!state)
    {
        return std::unexpected{
            QueryStatusFailed("Unknown query state `{}` for query: {}", magic_enum::enum_name(response.state()), queryId)};
    }
    return LocalQueryStatusSnapshot(queryId, *state, metrics);
}

std::expected<WorkerStatus, Exception> GRPCQuerySubmissionBackend::workerStatus(std::chrono::system_clock::time_point after) const
{
    grpc::ClientContext context;
    WorkerStatusRequest request;
    WorkerStatusResponse response;
    request.set_after_unix_timestamp_in_milli_seconds(
        std::chrono::duration_cast<std::chrono::milliseconds>(after.time_since_epoch()).count());
    const auto responseCode = stub->RequestStatus(&context, request, &response);
    if (!responseCode.ok())
    {
        return std::unexpected(UnknownException("GRPC Status: {}", responseCode.error_message()));
    }
    return deserializeWorkerStatus(&response);
}

std::expected<VersionInfo, Exception> GRPCQuerySubmissionBackend::version() const
{
    grpc::ClientContext context;
    const google::protobuf::Empty request;
    VersionResponse response;
    const auto responseCode = stub->RequestVersion(&context, request, &response);
    if (responseCode.error_code() == grpc::StatusCode::UNIMPLEMENTED)
    {
        return std::unexpected(
            NotImplemented("worker {} does not support the RequestVersion RPC; it was built before this client", workerConfig.host));
    }
    if (!responseCode.ok())
    {
        return std::unexpected(UnknownException("GRPC Status: {}", responseCode.error_message()));
    }
    return VersionInfo{response.version()};
}

std::expected<void, Exception> GRPCQuerySubmissionBackend::stop(QueryId queryId)
{
    grpc::ClientContext context;
    StopQueryRequest request;
    request.set_graceful(true);
    *request.mutable_queryid() = QueryPlanSerializationUtil::serializeQueryId(queryId);
    google::protobuf::Empty response;

    const auto status = stub->StopQuery(&context, request, &response);
    if (status.ok())
    {
        NES_DEBUG("Stopping query {} on node {} was successful.", queryId, workerConfig.host);
        return {};
    }

    return std::unexpected{NES::QueryStopFailed(
        "Status: {}\nMessage: {}\nDetail: {}", magic_enum::enum_name(status.error_code()), status.error_message(), status.error_details())};
}

std::expected<void, Exception> GRPCQuerySubmissionBackend::terminate(QueryId queryId)
{
    grpc::ClientContext context;
    StopQueryRequest request;
    request.set_graceful(false);
    *request.mutable_queryid() = QueryPlanSerializationUtil::serializeQueryId(queryId);
    google::protobuf::Empty response;

    const auto status = stub->StopQuery(&context, request, &response);
    if (status.ok())
    {
        NES_DEBUG("Stopping query {} on node {} was successful.", queryId, workerConfig.host);
        return {};
    }

    return std::unexpected{NES::QueryStopFailed(
        "Status: {}\nMessage: {}\nDetail: {}", magic_enum::enum_name(status.error_code()), status.error_message(), status.error_details())};
}

std::expected<void, Exception> GRPCQuerySubmissionBackend::resetChannels(std::vector<std::string> channels)
{
    grpc::ClientContext context;
    ResetChannelsRequest request;
    for (auto& channel : channels)
    {
        request.add_channels(std::move(channel));
    }
    google::protobuf::Empty response;

    const auto status = stub->ResetChannels(&context, request, &response);
    if (status.ok())
    {
        //NES_DEBUG("Stopping query {} on node {} was successful.", queryId, workerConfig.host);
        return {};
    }
    return std::unexpected{NES::QueryStopFailed(
        "Status: {}\nMessage: {}\nDetail: {}", magic_enum::enum_name(status.error_code()), status.error_message(), status.error_details())};
}

std::expected<void, Exception> GRPCQuerySubmissionBackend::rollEpochs(std::vector<ChannelEpochRoll> rolls)
{
    grpc::ClientContext context;
    RollEpochsRequest request;
    for (auto& roll : rolls)
    {
        auto* serializedRoll = request.add_rolls();
        serializedRoll->set_channel(std::move(roll.channel));
        serializedRoll->set_epoch(roll.epoch);
    }
    google::protobuf::Empty response;

    const auto status = stub->RollEpochs(&context, request, &response);
    if (status.ok())
    {
        return {};
    }
    return std::unexpected{UnknownException(
        "could not roll epochs on node {}\nStatus: {}\nMessage: {}\nDetail: {}",
        workerConfig.host,
        magic_enum::enum_name(status.error_code()),
        status.error_message(),
        status.error_details())};
}

std::expected<std::vector<ChannelCompletedEpoch>, Exception> GRPCQuerySubmissionBackend::collectEpochs(std::vector<std::string> channels)
{
    grpc::ClientContext context;
    CollectEpochsRequest request;
    for (auto& channel : channels)
    {
        request.add_channels(std::move(channel));
    }
    CollectEpochsReply response;

    const auto status = stub->CollectEpochs(&context, request, &response);
    if (!status.ok())
    {
        return std::unexpected{UnknownException(
            "could not collect epochs on node {}\nStatus: {}\nMessage: {}\nDetail: {}",
            workerConfig.host,
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }

    std::vector<ChannelCompletedEpoch> epochs;
    epochs.reserve(response.epochs_size());
    for (const auto& epoch : response.epochs())
    {
        ChannelCompletedEpoch completedEpoch{.channel = epoch.channel(), .completed = std::nullopt};
        if (epoch.completed())
        {
            completedEpoch.completed = CompletedCheckpointEpoch{
                .epoch = epoch.epoch(),
                .completedAt = std::chrono::system_clock::time_point(std::chrono::milliseconds(epoch.completedatms()))};
        }
        epochs.push_back(std::move(completedEpoch));
    }
    return epochs;
}

std::expected<void, Exception> GRPCQuerySubmissionBackend::registerFailpoints(std::string& config)
{
    grpc::ClientContext context;
    RegisterFailpointsRequest request;
    request.set_config(config);
    google::protobuf::Empty response;

    const auto status = stub->RegisterFailpoints(&context, request, &response);
    if (status.ok())
    {
        return {};
    }
    return std::unexpected{UnknownException(
        "could not register failpoints \nStatus: {}\nMessage: {}\nDetail: {}",
        magic_enum::enum_name(status.error_code()),
        status.error_message(),
        status.error_details())};
}

std::expected<std::vector<std::string>, Exception> GRPCQuerySubmissionBackend::checkFailpointsTriggered()
{
    grpc::ClientContext context;
    const google::protobuf::Empty request;
    CheckFailpointsTriggeredResponse response;

    const auto status = stub->CheckFailpointsTriggered(&context, request, &response);
    if (!status.ok())
    {
        return std::unexpected{UnknownException(
            "could not check triggered failpoints \nStatus: {}\nMessage: {}\nDetail: {}",
            magic_enum::enum_name(status.error_code()),
            status.error_message(),
            status.error_details())};
    }
    std::vector<std::string> pending;
    for (auto& tag : response.pendingfailpoints())
    {
        pending.emplace_back(tag);
    }
    return pending;
}

BackendProvider createGRPCBackend()
{
    return [](const WorkerConfig& config) { return std::make_unique<GRPCQuerySubmissionBackend>(config); };
}

}
