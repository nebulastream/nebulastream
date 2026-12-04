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
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include <Codecs/ChainedDecoder.hpp>
#include <Codecs/Decoder.hpp>
#include <Codecs/DecoderProvider.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Pipelines/PipelineStageDecoder.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Sinks/SinkProvider.hpp>
#include <Sources/SourceHandle.hpp>
#include <Sources/SourceProvider.hpp>
#include <Util/Overloaded.hpp>
#include <BackpressureChannel.hpp>
#include <CompiledQueryPlan.hpp>
#include <ErrorHandling.hpp>
#include <ExecutablePipelineStage.hpp>

namespace NES
{

std::ostream& operator<<(std::ostream& os, const ExecutableQueryPlan& instantiatedQueryPlan)
{
    std::function<void(const std::weak_ptr<ExecutablePipeline>&, size_t)> printNode
        = [&os, &printNode](const std::weak_ptr<ExecutablePipeline>& weakPipeline, size_t indent)
    {
        auto pipeline = weakPipeline.lock();
        os << std::string(indent * 4, ' ') << *pipeline->stage << "(" << pipeline->id << ")" << '\n';
        for (const auto& successor : pipeline->successors)
        {
            printNode(successor, indent + 1);
        }
    };

    for (const auto& [source, successors] : instantiatedQueryPlan.sources)
    {
        os << *source << '\n';
        for (const auto& successor : successors)
        {
            printNode(successor, 1);
        }
    }
    return os;
}

std::unique_ptr<ExecutableQueryPlan>
ExecutableQueryPlan::instantiate(CompiledQueryPlan& compiledQueryPlan, const SourceProvider& sourceProvider)
{
    std::vector<SourceWithSuccessor> instantiatedSources;

    std::unordered_map<OperatorId, std::vector<std::shared_ptr<ExecutablePipeline>>> instantiatedSinksWithSourcePredecessor;

    auto [backpressureController, backpressureListener] = createBackpressureChannel();

    if (compiledQueryPlan.sinks.size() != 1)
    {
        throw NotImplemented("Currently our execution model expects exactly one sink per query plan");
    }

    auto& [pipelineId, descriptor, predecessors] = compiledQueryPlan.sinks.front();

    auto sink = ExecutablePipeline::create(pipelineId, lower(std::move(backpressureController), descriptor), {});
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


    for (auto [originId, operatorId, descriptor, decoderDescriptors, sourceThreadPipeline, successors] : compiledQueryPlan.sources)
    {
        std::ranges::copy(instantiatedSinksWithSourcePredecessor[operatorId], std::back_inserter(successors));
        /// The source thread runs one decoder, so the decoders of a source run as one chain, in decoding order.
        /// The formatter parses the decoded bytes, so it runs after the decoders.
        std::unique_ptr<Decoder> decoder;
        const auto append = [&decoder](std::unique_ptr<Decoder> next)
        {
            if (decoder)
            {
                decoder = std::make_unique<ChainedDecoder>(std::move(decoder), std::move(next));
            }
            else
            {
                decoder = std::move(next);
            }
        };
        for (const auto& decoderDescriptor : decoderDescriptors)
        {
            append(provideDecoder(decoderDescriptor));
        }
        if (sourceThreadPipeline)
        {
            append(std::make_unique<PipelineStageDecoder>(sourceThreadPipeline->id, std::move(sourceThreadPipeline->stage)));
        }
        instantiatedSources.emplace_back(
            sourceProvider.lower(originId, backpressureListener, descriptor, std::move(decoder)), std::move(successors));
    }


    return std::make_unique<ExecutableQueryPlan>(compiledQueryPlan.queryId, compiledQueryPlan.pipelines, std::move(instantiatedSources));
}

ExecutableQueryPlan::ExecutableQueryPlan(
    QueryId queryId, std::vector<std::shared_ptr<ExecutablePipeline>> pipelines, std::vector<SourceWithSuccessor> instantiatedSources)
    : queryId(queryId), pipelines(std::move(pipelines)), sources(std::move(instantiatedSources))
{
}
}
