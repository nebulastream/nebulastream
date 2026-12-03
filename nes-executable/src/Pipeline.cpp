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
#include <Pipeline.hpp>


#include <atomic>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <ostream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/Execution/OperatorHandler.hpp>
#include <Util/ExecutionConfiguration.hpp>
#include <fmt/base.h>
#include <fmt/format.h>
#include <magic_enum/magic_enum.hpp>
#include <DecoderPhysicalOperator.hpp>
#include <ErrorHandling.hpp>
#include <PhysicalOperator.hpp>
#include <SinkPhysicalOperator.hpp>
#include <SourceDescriptorPhysicalOperator.hpp>

namespace NES
{

namespace
{
std::string operatorChainToString(const PhysicalOperator& op, int indent)
{
    std::string indentation(indent, ' ');
    std::string result = fmt::format("{}{}\n", indentation, op.toString());
    if (auto childOpt = op.getChild())
    {
        result += operatorChainToString(childOpt.value(), indent + 2);
    }
    return result;
}

std::string pipelineToString(const Pipeline& pipeline, uint16_t indent)
{
    fmt::memory_buffer buf;
    auto indentStr = std::string(indent, ' ');

    constexpr std::string_view kNoMode = "None";

    const auto executionConfiguration = pipeline.getExecutionConfiguration();
    const std::string_view modeName = executionConfiguration ? magic_enum::enum_name(executionConfiguration->getExecutionMode()) : kNoMode;

    fmt::format_to(
        std::back_inserter(buf), "{}Pipeline(ID({}), Provider({}))\n", indentStr, pipeline.getPipelineId().getRawValue(), modeName);

    fmt::format_to(
        std::back_inserter(buf), "{}  Operator chain:\n{}", indentStr, operatorChainToString(pipeline.getRootOperator(), indent + 4));

    if (const auto& sourceThreadPipeline = pipeline.getSourceThreadPipeline())
    {
        fmt::format_to(std::back_inserter(buf), "{}  Pipeline in Source Thread:\n", indentStr);
        fmt::format_to(std::back_inserter(buf), "{}", pipelineToString(*sourceThreadPipeline, indent + 4));
    }
    for (const auto& succ : pipeline.getSuccessors())
    {
        fmt::format_to(std::back_inserter(buf), "{}  Successor Pipeline:\n", indentStr);
        fmt::format_to(std::back_inserter(buf), "{}", pipelineToString(*succ, indent + 4));
    }
    return fmt::to_string(buf);
}

}

PipelineId getNextPipelineId()
{
    static std::atomic_uint64_t nextId{INITIAL_PIPELINE_ID.getRawValue()};
    return PipelineId(nextId++);
}

Pipeline::Pipeline(PhysicalOperator op) : rootOperator(std::move(op)), pipelineId(getNextPipelineId())
{
}

Pipeline::Pipeline(const SourceDescriptorPhysicalOperator& op) : rootOperator(op), pipelineId(getNextPipelineId())
{
}

Pipeline::Pipeline(const SinkPhysicalOperator& op) : rootOperator(op), pipelineId(getNextPipelineId())
{
}

bool Pipeline::isSourcePipeline() const
{
    return getRootOperator().tryGet<SourceDescriptorPhysicalOperator>().has_value();
}

bool Pipeline::isOperatorPipeline() const
{
    return not(isSinkPipeline() or isSourcePipeline());
}

bool Pipeline::isSinkPipeline() const
{
    return getRootOperator().tryGet<SinkPhysicalOperator>().has_value();
}

void Pipeline::prependOperator(const PhysicalOperator& newOp)
{
    PRECONDITION(not(isSourcePipeline() or isSinkPipeline()), "Cannot add new operator to source or sink pipeline");
    setRootOperator(newOp.withChild(getRootOperator()));
}

namespace
{
PhysicalOperator appendOperatorHelper(const PhysicalOperator& op, const PhysicalOperator& newOp)
{
    if (const auto child = op.getChild())
    {
        return op.withChild(appendOperatorHelper(*child, newOp));
    }
    return op.withChild(newOp);
}
}

void Pipeline::appendOperator(const PhysicalOperator& newOp)
{
    /// The source thread runs the decoders of its source, so they are the only operators in a source pipeline.
    PRECONDITION(
        not isSinkPipeline() and (not isSourcePipeline() or newOp.tryGet<DecoderPhysicalOperator>().has_value()),
        "Cannot add new operator to source or sink pipeline");
    setRootOperator(appendOperatorHelper(getRootOperator(), newOp));
}

void Pipeline::addSuccessor(const std::shared_ptr<Pipeline>& successor, const std::weak_ptr<Pipeline>& self)
{
    if (successor)
    {
        successor->predecessorPipelines.emplace_back(self);
        this->successorPipelines.emplace_back(successor);
    }
}

void Pipeline::removePredecessor(const Pipeline& pipeline)
{
    for (auto iter = predecessorPipelines.begin(); iter != predecessorPipelines.end(); ++iter)
    {
        if (iter->lock()->getPipelineId() == pipeline.getPipelineId())
        {
            predecessorPipelines.erase(iter);
            return;
        }
    }
}

const std::vector<std::shared_ptr<Pipeline>>& Pipeline::getSuccessors() const
{
    return successorPipelines;
}

void Pipeline::clearSuccessors()
{
    for (const auto& succ : successorPipelines)
    {
        succ->removePredecessor(*this);
    }
    successorPipelines.clear();
}

void Pipeline::clearPredecessors()
{
    for (const auto& pre : predecessorPipelines)
    {
        if (const auto prePipeline = pre.lock())
        {
            prePipeline->removeSuccessor(*this);
        }
    }
    predecessorPipelines.clear();
}

void Pipeline::removeSuccessor(const Pipeline& pipeline)
{
    for (auto iter = successorPipelines.begin(); iter != successorPipelines.end(); ++iter)
    {
        if (iter->get()->getPipelineId() == pipeline.getPipelineId())
        {
            successorPipelines.erase(iter);
            return;
        }
    }
}

std::ostream& operator<<(std::ostream& os, const Pipeline& p)
{
    os << pipelineToString(p, 0);
    return os;
}

const std::shared_ptr<Pipeline>& Pipeline::getSourceThreadPipeline() const
{
    return sourceThreadPipeline;
}

void Pipeline::setSourceThreadPipeline(std::shared_ptr<Pipeline> pipeline)
{
    PRECONDITION(isSourcePipeline(), "Only a source thread can run a pipeline on its source's buffers");
    PRECONDITION(successorPipelines.empty(), "The pipeline in the source thread must be the only consumer of its source");
    PRECONDITION(pipeline->isOperatorPipeline(), "The source thread can only run an operator pipeline");
    sourceThreadPipeline = std::move(pipeline);
}

std::optional<ExecutionConfiguration> Pipeline::getExecutionConfiguration() const
{
    return executionConfiguration;
}

const PhysicalOperator& Pipeline::getRootOperator() const
{
    return rootOperator;
}

PipelineId Pipeline::getPipelineId() const
{
    return pipelineId;
}

const std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& Pipeline::getOperatorHandlers() const
{
    return operatorHandlers;
}

std::unordered_map<OperatorHandlerId, std::shared_ptr<OperatorHandler>>& Pipeline::getOperatorHandlers()
{
    return operatorHandlers;
}

void Pipeline::setExecutionConfiguration(ExecutionConfiguration executionConfiguration)
{
    this->executionConfiguration = std::move(executionConfiguration);
}

void Pipeline::setRootOperator(const PhysicalOperator& op)
{
    rootOperator = op;
}

}
