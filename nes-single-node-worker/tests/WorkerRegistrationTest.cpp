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

#include <chrono>
#include <cstdint>
#include <limits>
#include <random>
#include <stop_token>
#include <string>
#include <utility>
#include <vector>

#include <google/protobuf/empty.pb.h>
#include <grpcpp/server_context.h>
#include <grpcpp/support/status.h>
#include <gtest/gtest.h>

#include <Configurations/ConfigParsing.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <CoordinatorRPCService.pb.h>
#include <ErrorHandling.hpp>
#include <GrpcService.hpp>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <SingleNodeWorkerRPCService.pb.h>
#include <StandaloneWorkerConfiguration.hpp>
#include <Version.hpp>
#include <WorkerRegistration.hpp>

namespace NES
{
namespace
{
StandaloneWorkerConfiguration configure(const std::vector<std::string>& arguments)
{
    auto result = resolveConfiguration<StandaloneWorkerConfiguration>(parseCommandLineConfig(arguments));
    if (not result)
    {
        throw InvalidConfigParameter("{}", result.error());
    }
    return std::move(*result);
}

TEST(WorkerRegistrationTest, onlyStandaloneWorkersWithHostnameRegister)
{
    EXPECT_FALSE(configure({}).registration);
    EXPECT_FALSE(configure({"--grpc=127.0.0.1:0", "--data_address=worker:9090"}).registration);
    for (const auto* const option : {"--coordinator=coordinator:7374", "--name=worker-1", "--max_operators=0"})
    {
        EXPECT_THROW(configure({option}), Exception) << option;
    }
    EXPECT_FALSE(resolveConfiguration<SingleNodeWorkerConfiguration>(parseCommandLineConfig({"--hostname=Worker-1"})));
}

TEST(WorkerRegistrationTest, defaultNamePreservesCaseAndControlAddressUsesSelectedPort)
{
    const auto [worker, registration] = configure({"--hostname=Worker-1.Example.org.", "--grpc=[::]:0"});
    if (not registration)
    {
        FAIL() << "Expected registration";
    }
    EXPECT_FALSE(registration->coordinator);
    EXPECT_EQ(worker.dataAddress, "worker-1.example.org.:9090");
    const auto request = WorkerJoin::makeRequest(*registration, worker.dataAddress, 65535);
    EXPECT_EQ(request.name(), "Worker-1.Example.org.");
    EXPECT_EQ(request.version(), versionInfo(SingleNodeWorkerBinaryName).getRawValue());
    EXPECT_EQ(request.control_addr(), "worker-1.example.org.:65535");
    EXPECT_EQ(request.data_addr(), worker.dataAddress);
    EXPECT_FALSE(request.has_max_operators());

    WorkerJoinReply reply;
    reply.set_canonical_name(request.name());
    const auto confirmed = WorkerJoin::confirmedName(request, reply);
    ASSERT_TRUE(confirmed);
    EXPECT_EQ(confirmed->view(), request.name());
    reply.set_canonical_name("worker-1.example.org.");
    EXPECT_FALSE(WorkerJoin::confirmedName(request, reply));
}

TEST(WorkerRegistrationTest, explicitIdentityAndCapacityAreIndependentOfAddresses)
{
    EXPECT_THROW(configure({"--hostname=[2001:0DB8::1]"}), Exception);
    for (const auto limit : {0, std::numeric_limits<int32_t>::max()})
    {
        const auto [worker, registration] = configure(
            {"--hostname=[2001:0DB8::1]",
             "--name=worker-2",
             "--coordinator=127.0.0.1:17374",
             "--data_address=Data.Example.org:09091",
             "--max_operators=" + std::to_string(limit)});
        if (not registration)
        {
            FAIL() << "Expected registration";
        }
        EXPECT_EQ(registration->coordinator, "127.0.0.1:17374");
        EXPECT_EQ(worker.dataAddress, "data.example.org:9091");
        const auto request = WorkerJoin::makeRequest(*registration, worker.dataAddress, 8080);
        EXPECT_EQ(request.name(), "worker-2");
        EXPECT_EQ(request.control_addr(), "[2001:db8::1]:8080");
        EXPECT_EQ(request.data_addr(), worker.dataAddress);
        EXPECT_TRUE(request.has_max_operators());
        EXPECT_EQ(request.max_operators(), limit);
    }
}

TEST(WorkerRegistrationTest, invalidAdvertisementsFailBeforeConnecting)
{
    for (const auto* const option :
         {"--name=bad/name",
          "--max_operators=-1",
          "--max_operators=2147483648",
          "--coordinator=host:0",
          "--data_address=host:65536",
          "--data_address=host:+80",
          "--data_address=[::]:90",
          "--data_address=[::ffff:0.0.0.0]:90",
          "--data_address=::1:90"})
    {
        EXPECT_THROW(configure({"--hostname=Worker-1", option}), Exception) << option;
    }
    for (const auto* const option : {"--hostname=0.0.0.0", "--hostname=192.0.2.999", "--hostname=bad_host", "--hostname=host:80"})
    {
        EXPECT_THROW(configure({option, "--name=valid"}), Exception) << option;
    }
    const auto [worker, registration] = configure({"--hostname=Worker-1", "--data_address=WORKER-1:08080"});
    if (not registration)
    {
        FAIL() << "Expected registration";
    }
    std::stop_source stop;
    stop.request_stop();
    const auto result = registerWorker(*registration, worker.dataAddress, 8080, stop.get_token());
    ASSERT_FALSE(result);
    EXPECT_NE(result.error().find("127.0.0.1:7374"), std::string::npos);
    EXPECT_NE(result.error().find("worker-1:8080"), std::string::npos);
}

TEST(WorkerRegistrationTest, callsAndBackoffShareOneDeadline)
{
    using Schedule = WorkerJoin::RetrySchedule;
    using std::chrono::milliseconds;
    using std::chrono::seconds;
    const Schedule::Clock::time_point start{};
    Schedule schedule{start};
    std::seed_seq seed{1, 2, 3};
    std::mt19937 random{seed};
    EXPECT_EQ(schedule.callTimeout(start), seconds{10});
    EXPECT_EQ(schedule.callTimeout(start + seconds{57}), seconds{3});
    EXPECT_EQ(schedule.callTimeout(start + seconds{60}), seconds{0});
    EXPECT_EQ(schedule.callTimeout(start + seconds{61}), seconds{0});
    for (const auto code : {grpc::INVALID_ARGUMENT, grpc::ALREADY_EXISTS, grpc::INTERNAL, grpc::CANCELLED})
    {
        EXPECT_FALSE(schedule.retryAt(code, start, random));
    }
    for (const auto base : {100, 200, 400, 800, 1600, 2000, 2000})
    {
        const auto retry = schedule.retryAt(grpc::UNAVAILABLE, start, random);
        if (not retry)
        {
            FAIL() << "Expected a retry";
        }
        EXPECT_GE(*retry - start, milliseconds{base - (base / 5)});
        EXPECT_LE(*retry - start, milliseconds{base + (base / 5)});
        EXPECT_LE(*retry - start, seconds{2});
    }
    EXPECT_EQ(schedule.retryAt(grpc::DEADLINE_EXCEEDED, start + milliseconds{59999}, random), start + seconds{60});
}

class GrpcServiceTest : public testing::Test
{
protected:
    const SingleNodeWorkerConfiguration config
        = resolveConfiguration<SingleNodeWorkerConfiguration>(
              parseCommandLineConfig({"--worker.total_memory_in_bytes=8MiB", "--worker.query_engine.number_of_worker_threads=1"}))
              .value();
    grpc::ServerContext context;
    const WorkerStatusRequest status{};
    WorkerStatusResponse response;
};

TEST_F(GrpcServiceTest, pendingRegistrationRejectsOperationsBeforeDeserialization)
{
    GRPCServer service{SingleNodeWorker{config}, true};
    const QueryStatusRequest query;
    QueryStatusReply reply;
    const StartQueryRequest start;
    StartQueryReply started;
    const StopQueryRequest stop;
    google::protobuf::Empty stopped;
    EXPECT_EQ(service.RequestStatus(&context, &status, &response).error_code(), grpc::UNAVAILABLE);
    EXPECT_EQ(service.RequestQueryStatus(&context, &query, &reply).error_code(), grpc::UNAVAILABLE);
    EXPECT_EQ(service.StartQuery(&context, &start, &started).error_code(), grpc::UNAVAILABLE);
    EXPECT_EQ(service.StopQuery(&context, &stop, &stopped).error_code(), grpc::UNAVAILABLE);

    service.completeRegistration(Host{"worker-1"});
    EXPECT_TRUE(service.RequestStatus(&context, &status, &response).ok());
}

TEST_F(GrpcServiceTest, workerServesImmediatelyWhenRegistrationIsDisabled)
{
    GRPCServer service{SingleNodeWorker{config}, false};
    EXPECT_TRUE(service.RequestStatus(&context, &status, &response).ok());
}
}
}
