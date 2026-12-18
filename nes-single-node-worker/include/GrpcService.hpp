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
#include <utility>
#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>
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

    /// Sends the full state of the worker, then a heartbeat with the state changes every period,
    /// and the full state again in place of every Nth heartbeat. Returns when the subscriber closes the stream
    /// or when stopSubscriptions() is called.
    grpc::Status SubscribeWorkerStatus(
        grpc::ServerContext* context, const SubscribeWorkerStatusRequest* request, grpc::ServerWriter<WorkerStatusUpdate>* writer) override;

    /// Ends every open and every later status subscription.
    /// grpc::Server::Shutdown() waits for all running calls, so it has to be called before the shutdown.
    void stopSubscriptions();

    explicit GRPCServer(SingleNodeWorker&& delegate) : delegate(std::move(delegate)) { }

private:
    SingleNodeWorker delegate;

    /// Waits for one heartbeat period. Returns true if stopSubscriptions() was called.
    bool waitForNextUpdateOrStop();

    std::mutex subscriptionMutex;
    std::condition_variable subscriptionsStopped;
    bool stopping = false;
};
}
