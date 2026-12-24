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

#include <functional>
#include <utility>

#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>

#include <Identifiers/Identifiers.hpp>
#include <Util/AtomicState.hpp>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerRPCService.grpc.pb.h>
#include <SingleNodeWorkerRPCService.pb.h>

namespace NES
{
/**
 * @brief GRPC Interface to interact with the SingleNodeWorker. It handles deserialization of requests and delegates them to the
 * @link SingleNodeWorker.
 */
class GRPCServer final : public WorkerRPCService::Service
{
public:
    grpc::Status StartQuery(grpc::ServerContext*, const StartQueryRequest*, StartQueryReply*) override;

    grpc::Status StopQuery(grpc::ServerContext*, const StopQueryRequest*, google::protobuf::Empty*) override;

    grpc::Status RequestQueryStatus(grpc::ServerContext*, const QueryStatusRequest*, QueryStatusReply*) override;

    grpc::Status RequestStatus(grpc::ServerContext* context, const WorkerStatusRequest* request, WorkerStatusResponse* response) override;

    grpc::Status RequestVersion(grpc::ServerContext* context, const google::protobuf::Empty* request, VersionResponse* response) override;

    GRPCServer(SingleNodeWorker&& delegate, const bool requiresRegistration)
        : delegate{std::move(delegate)}, registration{requiresRegistration ? Registration{Pending{}} : Registration{Disabled{}}}
    {
    }

    void completeRegistration(Host workerName);

private:
    struct Disabled
    {
    };

    struct Pending
    {
    };

    struct Registered
    {
        Host workerName;
    };

    using Registration = AtomicState<Disabled, Pending, Registered>;

    grpc::Status withReadyWorker(const std::function<grpc::Status()>& operation, grpc::ServerContext* context);

    SingleNodeWorker delegate;
    Registration registration;
};
}
