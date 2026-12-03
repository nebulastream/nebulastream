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

#include <memory>
#include <optional>
#include <variant>
#include <vector>
#include <Codecs/DecoderDescriptor.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ExecutablePipelineStage.hpp>

namespace NES
{

struct ExecutablePipeline
{
    static std::shared_ptr<ExecutablePipeline> create(
        PipelineId id, std::unique_ptr<ExecutablePipelineStage> stage, const std::vector<std::shared_ptr<ExecutablePipeline>>& successors);

    PipelineId id;
    std::unique_ptr<ExecutablePipelineStage> stage;
    std::vector<std::weak_ptr<ExecutablePipeline>> successors;
};

struct CompiledQueryPlan
{
    struct Source
    {
        /// The Source representation in the `CompiledQueryPlan` is still an abstract source representation. During Query Instantiation
        /// the descriptor and originId are instantiated into concrete source implementation.
        OriginId originId;
        OperatorId operatorId;
        SourceDescriptor descriptor;
        /// Set if the source thread runs a decoder on the bytes that the source reads.
        std::optional<DecoderDescriptor> decoder;
        /// Set if the source's input formatter runs sequentially: the source thread runs this pipeline on the decoded bytes.
        /// The source emits the pipeline's output, so the successors below consume it.
        std::shared_ptr<ExecutablePipeline> sourceThreadPipeline;

        /// Sources do not have any predecessors
        std::vector<std::weak_ptr<ExecutablePipeline>> successors;
    };

    struct Sink
    {
        PipelineId id;
        /// The Sink representation in the `CompiledQueryPlan` is still an abstract sink representation. During Query Instantiation
        /// the descriptor is instantiated into concrete sink implementation.
        SinkDescriptor descriptor;

        /// Sinks do not have any successors
        std::vector<std::variant<OperatorId, std::weak_ptr<ExecutablePipeline>>> predecessor;
    };

    static std::unique_ptr<CompiledQueryPlan> create(
        QueryId queryId, std::vector<std::shared_ptr<ExecutablePipeline>> pipelines, std::vector<Sink> sinks, std::vector<Source> sources);

    QueryId queryId;
    std::vector<std::shared_ptr<ExecutablePipeline>> pipelines;
    std::vector<Sink> sinks;
    std::vector<Source> sources;
};
}
