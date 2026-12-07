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

#include <QueryManager/EmbeddedWorkerQuerySubmissionBackend.hpp>

#include <chrono>
#include <memory>
#include <mutex>
#include <stop_token>
#include <string>
#include <utility>
#include <variant>
#include <Listeners/QueryLog.hpp>
#include <Plans/LogicalPlan.hpp>
#include <QueryManager/QueryManager.hpp>
#include <Util/Overloaded.hpp>
#include <folly/concurrency/UnboundedQueue.h>
#include <grpcpp/support/status_code_enum.h>
#include <ErrorHandling.hpp>
#include <FaultSimulator.hpp>
#include <QueryId.hpp>
#include <QueryStatus.hpp>
#include <SingleNodeWorker.hpp>
#include <SingleNodeWorkerConfiguration.hpp>
#include <Thread.hpp>
#include <Version.hpp>
#include <WorkerConfig.hpp>
#include <WorkerStatus.hpp>

namespace NES::detail
{
namespace
{
struct Stop
{
};

struct StartQuery
{
    LogicalPlan plan;
};

struct StopQuery
{
    QueryId id;
    bool graceful;
};

struct QueryStatusQuery
{
    QueryId id;
};

struct WorkerStatusQuery
{
    std::chrono::system_clock::time_point after;
};

struct ResetWorkerCommand
{
    bool isCrashSimulation;
};

struct RegisterFailpointsCommand
{
    std::string config;
};

struct ResetChannelsCommand
{
    std::vector<std::string> channels;
};

struct RollEpochsCommand
{
    std::vector<ChannelEpochRoll> rolls;
};

struct CollectEpochsQuery
{
    std::vector<std::string> channels;
};

struct StartQueryReply
{
    std::expected<QueryId, Exception> reply;
};

struct StopQueryReply
{
    std::expected<void, Exception> reply;
};

struct QueryStatusReply
{
    std::expected<LocalQueryStatusSnapshot, Exception> reply;
};

struct WorkerStatusReply
{
    std::expected<WorkerStatus, Exception> reply;
};

struct ResetWorkerReply
{
    std::expected<void, Exception> reply;
};

struct RegisterFailpointsReply
{
    std::expected<void, Exception> reply;
};

struct ResetChannelsReply
{
    std::expected<void, Exception> reply;
};

struct RollEpochsReply
{
    std::expected<void, Exception> reply;
};

struct CollectEpochsReply
{
    std::expected<std::vector<ChannelCompletedEpoch>, Exception> reply;
};

using Request = std::variant<
    Stop,
    StartQuery,
    StopQuery,
    QueryStatusQuery,
    WorkerStatusQuery,
    ResetWorkerCommand,
    RegisterFailpointsCommand,
    ResetChannelsCommand,
    RollEpochsCommand,
    CollectEpochsQuery>;
/// `std::monostate` first so the variant is default-constructible — needed because
/// folly's `dequeue(T&)` writes into an existing slot. It is never actually pushed.
using Reply = std::variant<
    std::monostate,
    StartQueryReply,
    StopQueryReply,
    QueryStatusReply,
    WorkerStatusReply,
    ResetWorkerReply,
    RegisterFailpointsReply,
    ResetChannelsReply,
    RollEpochsReply,
    CollectEpochsReply>;

template <typename F>
auto withKillSwitch(F&& f)
{
    using Result = std::invoke_result_t<F>;
    auto killed = [] { return Result{std::unexpected(Exception{"connection was killed", grpc::StatusCode::UNAVAILABLE})}; };

    if (getActiveFaultContext()->simulator.checkNetworkFault())
    {
        return killed();
    }

    Result result = std::invoke(std::forward<F>(f));

    if (getActiveFaultContext()->simulator.checkNetworkFault())
    {
        return killed();
    }

    return result;
}

}

/// All shared state between callers and the single worker thread lives here:
/// the request/reply queues, the mutex that serializes callers, the config,
/// and the worker thread itself. The header forward-declares this so the
/// backend is a thin pimpl wrapper.
class Channel
{
public:
    Channel(WorkerConfig cfg, const SingleNodeWorkerConfiguration& workerConfiguration)
        : config(std::move(cfg))
        , thread(
              "main",
              this->config.host,
              [&requests = this->requests, &replies = this->replies, config = this->config, workerConfiguration](
                  const std::stop_token& stopToken) { runWorker(stopToken, requests, replies, config, workerConfiguration); })
    {
    }

    std::expected<QueryId, Exception> start(LogicalPlan plan) { return submit<StartQueryReply>(StartQuery{.plan = std::move(plan)}); }

    std::expected<void, Exception> stop(QueryId id, bool graceful)
    {
        return submit<StopQueryReply>(StopQuery{.id = std::move(id), .graceful = graceful});
    }

    std::expected<LocalQueryStatusSnapshot, Exception> status(QueryId id) const
    {
        return submit<QueryStatusReply>(QueryStatusQuery{.id = std::move(id)});
    }

    std::expected<WorkerStatus, Exception> workerStatus(std::chrono::system_clock::time_point after) const
    {
        return submit<WorkerStatusReply>(WorkerStatusQuery{.after = after});
    }

    std::expected<void, Exception> resetWorker(bool isCrashSimulation)
    {
        return submit<ResetWorkerReply>(ResetWorkerCommand{isCrashSimulation});
    }

    std::expected<void, Exception> registerFailpoints(std::string& failpointsConfig)
    {
        return submit<RegisterFailpointsReply>(RegisterFailpointsCommand{failpointsConfig});
    }

    std::expected<void, Exception> resetChannels(std::vector<std::string> channels)
    {
        return submit<ResetChannelsReply>(ResetChannelsCommand{std::move(channels)});
    }

    std::expected<void, Exception> rollEpochs(std::vector<ChannelEpochRoll> rolls)
    {
        return submit<RollEpochsReply>(RollEpochsCommand{std::move(rolls)});
    }

    std::expected<std::vector<ChannelCompletedEpoch>, Exception> collectEpochs(std::vector<std::string> channels)
    {
        return submit<CollectEpochsReply>(CollectEpochsQuery{std::move(channels)});
    }


private:
    static void runWorker(
        const std::stop_token& stopToken,
        folly::UMPSCQueue<Request, /*MayBlock*/ true>& requests,
        folly::USPSCQueue<Reply, /*MayBlock*/ true>& replies,
        const WorkerConfig& config,
        const SingleNodeWorkerConfiguration& workerConfiguration)
    {
        initActiveFaultContext(config.host);
        /// Start with the per-worker topology config, then overlay only
        /// explicitly-set CLI values so that CLI args take highest priority
        /// but topology values aren't clobbered by CLI defaults.
        SingleNodeWorkerConfiguration mergedConfig = config.config;
        mergedConfig.applyExplicitlySetFrom(workerConfiguration);

        /// Set grpc/data from topology (these always come from cluster config)
        mergedConfig.grpcAddressUri.setValue(config.host.getRawValue());
        mergedConfig.dataAddress.setValue(config.dataAddress);
        SingleNodeWorker worker(mergedConfig, config.host);

        /// On stop, push a poison `Stop` request so the blocking dequeue below wakes up.
        const std::stop_callback poison(stopToken, [&]() { requests.enqueue(Request{Stop{}}); });

        while (!stopToken.stop_requested())
        {
            Request request;
            requests.dequeue(request);
            if (std::holds_alternative<Stop>(request))
            {
                break;
            }
            Reply reply = std::visit(
                Overloaded{
                    [](Stop) -> Reply { std::unreachable(); },
                    [&](StartQuery& request) -> Reply
                    { return withKillSwitch([&] { return StartQueryReply{.reply = worker.startQuery(std::move(request.plan))}; }); },
                    [&](const StopQuery& request) -> Reply
                    { return withKillSwitch([&] { return StopQueryReply{.reply = worker.stopQuery(request.id, request.graceful)}; }); },
                    [&](const QueryStatusQuery& request) -> Reply
                    { return withKillSwitch([&] { return QueryStatusReply{.reply = worker.getQueryStatus(request.id)}; }); },
                    [&](const WorkerStatusQuery& request) -> Reply
                    { return withKillSwitch([&] { return WorkerStatusReply{.reply = worker.getWorkerStatus(request.after)}; }); },
                    [&](const ResetWorkerCommand& request) -> Reply
                    {
                        if (request.isCrashSimulation)
                        {
                            worker = SingleNodeWorker(mergedConfig, config.host);
                            return ResetWorkerReply{};
                        }
                        else
                        {
                            INVARIANT(false, "change this invariant if we ever actually use reset messages");
                            return withKillSwitch(
                                [&]
                                {
                                    worker = SingleNodeWorker(mergedConfig, config.host);
                                    return ResetWorkerReply{};
                                });
                        }
                    },
                    [&](const RegisterFailpointsCommand& request) -> Reply
                    {
                        return withKillSwitch(
                            [&]
                            {
                                getActiveFaultContext()->configure(request.config);
                                return RegisterFailpointsReply{};
                            });
                    },
                    [&](ResetChannelsCommand& request) -> Reply
                    {
                        return withKillSwitch([&]
                                              { return ResetChannelsReply{.reply = worker.resetChannels(std::move(request.channels))}; });
                    },
                    [&](RollEpochsCommand& request) -> Reply
                    { return withKillSwitch([&] { return RollEpochsReply{.reply = worker.rollEpochs(std::move(request.rolls))}; }); },
                    [&](CollectEpochsQuery& request) -> Reply
                    {
                        return withKillSwitch([&]
                                              { return CollectEpochsReply{.reply = worker.collectEpochs(std::move(request.channels))}; });
                    }},
                request);
            replies.enqueue(std::move(reply));
        }
        /// `worker` is destroyed here, on the same thread it was constructed on.
    }

    /// Send a request to the worker thread, block until its reply lands, and
    /// extract the alternative the caller expects. The mutex guarantees only
    /// one (request, reply) pair is in flight at a time, so the reply we pop
    /// here is the one for the request we just enqueued.
    template <typename ReplyT, typename RequestT>
    decltype(ReplyT::reply) submit(RequestT request) const
    {
        const std::lock_guard lock(submitMutex);
        requests.enqueue(Request{std::move(request)});
        Reply reply;
        replies.dequeue(reply);
        return std::move(std::get<ReplyT>(reply).reply);
    }

    /// `mutable` so const observers (`status`, `workerStatus`) can post requests.
    mutable folly::UMPSCQueue<Request, /*MayBlock*/ true> requests;
    mutable folly::USPSCQueue<Reply, /*MayBlock*/ true> replies;
    mutable std::mutex submitMutex;
    WorkerConfig config;
    /// Must be declared last: its body references the queues above, and on
    /// destruction the jthread requests stop and joins before earlier members go.
    Thread thread;
};
}

namespace NES
{

EmbeddedWorkerQuerySubmissionBackend::EmbeddedWorkerQuerySubmissionBackend(
    WorkerConfig config, SingleNodeWorkerConfiguration workerConfiguration)
    : host(config.host), channel(std::make_unique<detail::Channel>(config, std::move(workerConfiguration)))
{
    FaultContextRegistry::instance().getFaultContext(config.host)->firstStartup = std::chrono::system_clock::now();
    FaultContextRegistry::instance().getFaultContext(config.host)->simulator.setCrashCallback([&] { this->channel->resetWorker(true); });
}

// TODO clear fault sim callback??
EmbeddedWorkerQuerySubmissionBackend::~EmbeddedWorkerQuerySubmissionBackend() = default;

std::expected<QueryId, Exception> EmbeddedWorkerQuerySubmissionBackend::start(LogicalPlan plan)
{
    return channel->start(std::move(plan));
}

std::expected<void, Exception> EmbeddedWorkerQuerySubmissionBackend::stop(QueryId queryId)
{
    return channel->stop(queryId, true);
}

std::expected<void, Exception> EmbeddedWorkerQuerySubmissionBackend::terminate(QueryId queryId)
{
    return channel->stop(queryId, false);
}

std::expected<void, Exception> EmbeddedWorkerQuerySubmissionBackend::resetChannels(std::vector<std::string> channels)
{
    return channel->resetChannels(std::move(channels));
}

std::expected<void, Exception> EmbeddedWorkerQuerySubmissionBackend::rollEpochs(std::vector<ChannelEpochRoll> rolls)
{
    return channel->rollEpochs(std::move(rolls));
}

std::expected<std::vector<ChannelCompletedEpoch>, Exception>
EmbeddedWorkerQuerySubmissionBackend::collectEpochs(std::vector<std::string> channels)
{
    return channel->collectEpochs(std::move(channels));
}

std::expected<void, Exception> EmbeddedWorkerQuerySubmissionBackend::registerFailpoints(std::string& config)
{
    return channel->registerFailpoints(config);
}

std::expected<std::vector<std::string>, Exception> EmbeddedWorkerQuerySubmissionBackend::checkFailpointsTriggered()
{
    return FaultContextRegistry::instance().getFaultContext(host)->pendingFailpoints();
}

std::expected<LocalQueryStatusSnapshot, Exception> EmbeddedWorkerQuerySubmissionBackend::status(QueryId queryId) const
{
    return channel->status(queryId);
}

std::expected<WorkerStatus, Exception> EmbeddedWorkerQuerySubmissionBackend::workerStatus(std::chrono::system_clock::time_point after) const
{
    return channel->workerStatus(after);
}

std::expected<VersionInfo, Exception> EmbeddedWorkerQuerySubmissionBackend::version() const
{
    return versionInfo(SingleNodeWorkerBinaryName);
}

BackendProvider createEmbeddedBackend(const SingleNodeWorkerConfiguration& workerConfiguration)
{
    return [workerConfiguration](const WorkerConfig& config) /// NOLINT(bugprone-exception-escape)
    { return std::make_unique<EmbeddedWorkerQuerySubmissionBackend>(config, workerConfiguration); };
}

}
