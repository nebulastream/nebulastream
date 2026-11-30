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

#include <ExecutableQueryPlan.hpp>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <memory>
#include <ostream>
#include <ranges>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Sinks/SinkProvider.hpp>
#include <Sources/SourceHandle.hpp>
#include <Sources/SourceProvider.hpp>
#include <Util/Overloaded.hpp>
#include <BackpressureManager.hpp>
#include <CompiledQueryPlan.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>
#include <QueryId.hpp>

namespace NES
{

std::ostream& operator<<(std::ostream& os, const ExecutableQueryPlan& instantiatedQueryPlan)
{
    std::unordered_set<PipelineId> printed;
    std::function<void(const std::weak_ptr<ExecutablePipeline>&, size_t)> printNode
        = [&os, &printNode, &printed](const std::weak_ptr<ExecutablePipeline>& weakPipeline, size_t depth)
    {
        const auto pipeline = weakPipeline.lock();
        const std::string indent(depth * 2, ' ');
        os << indent << "pipeline " << pipeline->id;
        if (!printed.insert(pipeline->id).second)
        {
            os << " (see above)\n";
            return;
        }
        std::stringstream stage;
        stage << *pipeline->stage;
        const auto lines = std::views::split(stage.str(), '\n') | std::ranges::to<std::vector<std::string>>();
        if (lines.size() == 1)
        {
            os << ": " << lines.front() << '\n';
        }
        else
        {
            os << '\n';
            for (const auto& line : lines)
            {
                os << indent << "  " << line << '\n';
            }
        }
        for (const auto& successor : pipeline->successors)
        {
            printNode(successor, depth + 1);
        }
    };

    for (const auto& [source, successors] : instantiatedQueryPlan.sources)
    {
        os << "  " << *source << '\n';
        for (const auto& successor : successors)
        {
            printNode(successor, 2);
        }
    }
    return os;
}

std::unique_ptr<ExecutableQueryPlan>
ExecutableQueryPlan::instantiate(CompiledQueryPlan& compiledQueryPlan, const SourceProvider& sourceProvider)
{
    std::vector<SourceWithSuccessor> instantiatedSources;

    std::unordered_map<OperatorId, std::vector<std::shared_ptr<ExecutablePipeline>>> instantiatedSinksWithSourcePredecessor;

    auto backpressure = std::make_shared<const BackpressureManager>(
        compiledQueryPlan.sources | std::views::transform([](const auto& source) { return source.originId; })
            | std::ranges::to<std::vector>(),
        compiledQueryPlan.origins);

    if (compiledQueryPlan.sinks.size() != 1)
    {
        throw NotImplemented("Currently our execution model expects exactly one sink per query plan");
    }

    auto& [pipelineId, descriptor, predecessors] = compiledQueryPlan.sinks.front();

    auto sink = ExecutablePipeline::create(pipelineId, lower(descriptor), {});
    compiledQueryPlan.pipelines.push_back(sink);
    for (const auto& predecessor : predecessors)
    {
        std::visit(
            Overloaded{
                [&](const OperatorId& source) { instantiatedSinksWithSourcePredecessor[source].push_back(sink); },
                [&](const std::weak_ptr<ExecutablePipeline>& pipeline) { pipeline.lock()->successors.push_back(sink); },
            },
            predecessor);
    }


    for (auto [originId, operatorId, descriptor, successors] : compiledQueryPlan.sources)
    {
        std::ranges::copy(instantiatedSinksWithSourcePredecessor[operatorId], std::back_inserter(successors));
        instantiatedSources.emplace_back(
            sourceProvider.lower(originId, backpressure->getListener(originId), descriptor), std::move(successors));
    }


    return std::make_unique<ExecutableQueryPlan>(
        compiledQueryPlan.queryId, compiledQueryPlan.pipelines, std::move(instantiatedSources), std::move(backpressure));
}

ExecutableQueryPlan::ExecutableQueryPlan(
    QueryId queryId,
    std::vector<std::shared_ptr<ExecutablePipeline>> pipelines,
    std::vector<SourceWithSuccessor> instantiatedSources,
    std::shared_ptr<const BackpressureManager> backpressure)
    : queryId(std::move(queryId))
    , pipelines(std::move(pipelines))
    , sources(std::move(instantiatedSources))
    , backpressure(std::move(backpressure))
{
}
}
