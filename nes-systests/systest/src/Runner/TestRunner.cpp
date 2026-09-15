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

#include <Runner/TestRunner.hpp>

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <map>
#include <ranges>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <variant>
#include <vector>

#include <fmt/format.h>
#include <folly/MPMCQueue.h>
#include <folly/ScopeGuard.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <rust/cxx.h>

#include <Config/Config.hpp>
#include <Model/RunnablePartition.hpp>
#include <Model/RunnableTestFile.hpp>
#include <Model/TestCaseId.hpp>
#include <Model/Verdict.hpp>
#include <ResultChecker/OutcomeChecker.hpp>
#include <Runner/Cluster.hpp>
#include <Runner/DataStaging.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Overloaded.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{

TestCaseId createIdOf(const RunnablePartition& partition, const RewrittenTestCase& testCase)
{
    return TestCaseId{.originFile = partition.file.name, .queryIdInFile = getTestCaseNumber(testCase), .overrides = partition.overrides};
}

/// One skip entry per test case of the file, so the report keeps its total.
void appendSkipped(std::vector<ReportEntry>& rejected, const RunnablePartition& partition, const std::string& reason)
{
    for (const auto& testCase : partition.file.testCases)
    {
        rejected.push_back(ReportEntry{.id = createIdOf(partition, testCase), .outcome = Skipped{.reason = reason}});
    }
}

}

TestRunner::TestRunner(const SystestConfiguration& config, const Cluster& cluster, std::vector<RunnablePartition> partitions)
    : cluster{cluster}, queryTimeout{std::chrono::seconds{config.queryTimeoutSeconds}}
{
    setUpPartitions.reserve(partitions.size());
    for (auto& partition : partitions)
    {
        const auto& [overrides, runnable] = partition;
        if (not overrides.empty() and not cluster.runsInThisProcess())
        {
            appendSkipped(rejected, partition, "a remote run cannot apply the settings of this file to workers that are already running");
            continue;
        }
        try
        {
            for (const auto& sql : stage(runnable))
            {
                if (const auto outcome = submit(sql, Bridge::WaitMode::None); not outcome.errors.empty())
                {
                    throw TestException("setup statement failed: {}: {}", sql, std::string{outcome.errors.front().msg});
                }
            }
            setUpPartitions.push_back(std::move(partition));
        }
        catch (const std::exception& exception)
        {
            rejected.push_back(createFailedFileEntry(runnable.name, overrides, "could not run", exception));
            appendSkipped(rejected, partition, "the file's setup failed");
        }
    }
}

Bridge::StatementOutcome TestRunner::submit(const std::string_view sql, const Bridge::WaitMode wait) const
{
    return cluster.get().getCoordinator().submit(rust::Str{sql.data(), sql.size()}, wait, static_cast<uint64_t>(queryTimeout.count()));
}

Bridge::StatementOutcome TestRunner::runQuery(const std::string_view sql) const
{
    auto outcome = submit(sql, Bridge::WaitMode::UntilCompleted);
    if (not outcome.errors.empty() and outcome.errors.front().code == static_cast<uint16_t>(ErrorCode::QueryWaitTimeout)
        and outcome.query_status != Bridge::QueryStatus::NoQuery)
    {
        if (const auto stopped = submit(fmt::format("STOP QUERY WHERE ID = {}", outcome.query_id), Bridge::WaitMode::None);
            not stopped.errors.empty())
        {
            NES_WARNING("could not stop query {} after its timeout: {}", outcome.query_id, std::string{stopped.errors.front().msg});
        }
    }
    return outcome;
}

std::vector<ReportEntry> TestRunner::submitAll(const size_t concurrency, const Observer& observe)
{
    std::vector<Job> jobs;
    for (const auto& partition : setUpPartitions)
    {
        for (const auto& testCase : partition.file.testCases)
        {
            jobs.push_back(Job{.partition = partition, .testCase = testCase, .reportSlot = jobs.size()});
        }
    }

    const auto threads = std::max(concurrency, size_t{1});
    /// The analyzer reports a pointer subtraction inside the queue's constructor, which is third-party code.
    /// NOLINTNEXTLINE(clang-analyzer-security.PointerSub)
    folly::MPMCQueue<const Job*> toSubmit{jobs.size() + threads};
    folly::MPMCQueue<Submitted> finished{jobs.size() + threads};

    const auto submitJobs = [&]
    {
        const Job* job = nullptr;
        for (toSubmit.blockingRead(job); job != nullptr; toSubmit.blockingRead(job))
        {
            Submitted result{.job = job, .outcomes = {}};
            std::visit(
                Overloaded{
                    [&](const RewrittenQuery& query) { result.outcomes.push_back(runQuery(query.sql)); },
                    [&](const RewrittenDifferential& block)
                    {
                        result.outcomes.push_back(runQuery(block.firstSql));
                        if (result.outcomes.back().errors.empty())
                        {
                            result.outcomes.push_back(runQuery(block.secondSql));
                        }
                    },
                    [&](const RewrittenExplain& explain) { result.outcomes.push_back(submit(explain.sql, Bridge::WaitMode::None)); }},
                job->testCase.action);
            finished.blockingWrite(std::move(result));
        }
    };
    std::vector<std::jthread> submitters;
    submitters.reserve(threads);
    SCOPE_EXIT
    {
        const Job* skipped = nullptr;
        while (toSubmit.read(skipped))
        {
        }
        std::ranges::for_each(submitters, [&](const auto&) { toSubmit.blockingWrite(nullptr); });
    };
    while (submitters.size() < threads)
    {
        submitters.emplace_back(submitJobs);
    }

    /// The loop hands out a test case only after it has checked an earlier one.
    /// A measuring run has one submitter, so no query runs during a result comparison, which would distort its time.
    size_t handedOut = 0;
    std::map<size_t, ReportEntry> checked;
    for (size_t reported = 0; reported < jobs.size(); ++reported)
    {
        for (; handedOut < std::min(jobs.size(), reported + threads); ++handedOut)
        {
            toSubmit.blockingWrite(&jobs.at(handedOut));
        }
        Submitted result;
        finished.blockingRead(result);
        const auto& [partition, testCase, reportSlot] = *result.job;
        ReportEntry entry{
            .id = createIdOf(partition, testCase), .outcome = checkTestCase(result.outcomes, testCase, partition.file.originalNames)};
        if (observe)
        {
            const auto timings = result.outcomes
                | std::views::transform([](const Bridge::StatementOutcome& outcome)
                                        { return StatementTiming{.execution = std::chrono::milliseconds{outcome.execution_ms}}; })
                | std::ranges::to<std::vector>();
            observe(entry, testCase, timings);
        }
        checked.emplace(reportSlot, std::move(entry));
    }
    return checked | std::views::values | std::ranges::to<std::vector>();
}

}
