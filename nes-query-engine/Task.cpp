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

#include <Task.hpp>

#include <cstddef>
#include <functional>
#include <memory>
#include <tuple>
#include <utility>
#include <variant>
#include <Identifiers/Identifiers.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <EngineLogger.hpp>
#include <ErrorHandling.hpp>
#include <ExecutableQueryPlan.hpp>
#include <PipelineExecutionContext.hpp>
#include <RunningQueryPlan.hpp>

namespace NES
{


TaskCallback::OnComplete::OnComplete(onComplete callback) : callback(std::move(callback))
{
}

TaskCallback::OnSuccess::OnSuccess(onSuccess callback) : callback(std::move(callback))
{
}

TaskCallback::OnFailure::OnFailure(onFailure callback) : callback(std::move(callback))
{
}

void TaskCallback::callOnComplete()
{
    if (onCompleteCallback)
    {
        ENGINE_LOG_DEBUG("TaskCallback::callOnComplete");
        onCompleteCallback();
    }
}

void TaskCallback::callOnSuccess()
{
    if (onSuccessCallback)
    {
        ENGINE_LOG_DEBUG("TaskCallback::callOnSuccess");
        onSuccessCallback();
    }
}

void TaskCallback::callOnFailure(Exception exception)
{
    if (onFailureCallback)
    {
        ENGINE_LOG_ERROR("TaskCallback::callOnFailure");
        onFailureCallback(std::move(exception));
    }
}

std::tuple<TaskCallback::OnComplete, TaskCallback::OnFailure, TaskCallback::OnSuccess> TaskCallback::take() &&
{
    auto callbacks = std::make_tuple(
        OnComplete{std::move(onCompleteCallback)}, OnFailure{std::move(onFailureCallback)}, OnSuccess{std::move(onSuccessCallback)});
    this->onCompleteCallback = {};
    this->onSuccessCallback = {};
    this->onFailureCallback = {};
    return callbacks;
}

void TaskCallback::processArgs(OnComplete onComplete)
{
    onCompleteCallback = std::move(onComplete.callback);
}

void TaskCallback::processArgs(OnSuccess onSuccess)
{
    onSuccessCallback = std::move(onSuccess.callback);
}

void TaskCallback::processArgs(OnFailure onFailure)
{
    onFailureCallback = std::move(onFailure.callback);
}

BaseTask::BaseTask(QueryId queryId, TaskCallback callback) : queryId(queryId), callback(std::move(callback))
{
}

void BaseTask::complete()
{
    callback.callOnComplete();
}

void BaseTask::succeed()
{
    callback.callOnSuccess();
}

void BaseTask::fail(Exception exception)
{
    callback.callOnFailure(std::move(exception));
}

WorkTask::WorkTask(
    QueryId queryId, PipelineId pipelineId, std::weak_ptr<RunningQueryPlanNode> pipeline, TupleBuffer buf, TaskCallback callback)
    : BaseTask(queryId, std::move(callback)), pipeline(std::move(pipeline)), pipelineId(pipelineId), buf(std::move(buf))
{
}

void WorkTask::complete()
{
    BaseTask::complete();
    if (!std::exchange(countedInPipeline, false))
    {
        return;
    }
    if (const auto node = pipeline.lock())
    {
        const auto updatedCount = node->pendingTasks.fetch_sub(1) - 1;
        ENGINE_LOG_DEBUG("Decreasing number of pending tasks on pipeline {}-{} to {}", node->queryId, node->id, updatedCount);
        INVARIANT(updatedCount >= 0, "ThreadPool returned a negative number of pending tasks.");
    }
    else
    {
        ENGINE_LOG_WARNING("Node Expired and pendingTasks could not be reduced");
    }
}

void WorkTask::fail(Exception exception)
{
    if (!countedInPipeline)
    {
        BaseTask::fail(std::move(exception));
        return;
    }
    const auto node = pipeline.lock();
    if (!node)
    {
        ENGINE_LOG_ERROR("Query Failure could not be reported as query has already been terminated. Original Error: {}", exception.what());
        return;
    }
    BaseTask::fail(exception);
    node->fail(std::move(exception));
}

StartPipelineTask::StartPipelineTask(
    QueryId queryId, PipelineId pipelineId, TaskCallback callback, std::weak_ptr<RunningQueryPlanNode> pipeline)
    : BaseTask(std::move(queryId), std::move(callback)), pipeline(std::move(pipeline)), pipelineId(std::move(pipelineId))
{
}

StopPipelineTask::StopPipelineTask(QueryId queryId, std::unique_ptr<RunningQueryPlanNode> pipeline, TaskCallback callback) noexcept
    : BaseTask(queryId, std::move(callback)), pipeline(std::move(pipeline))
{
}

StopSourceTask::StopSourceTask(QueryId queryId, std::weak_ptr<RunningSource> target, size_t attempts, TaskCallback callback)
    : BaseTask(queryId, std::move(callback)), attempts(attempts), target(std::move(target))
{
}

FailSourceTask::FailSourceTask() : exception(nullptr)
{
}

FailSourceTask::FailSourceTask(QueryId queryId, std::weak_ptr<RunningSource> target, Exception exception, TaskCallback callback)
    : BaseTask(queryId, std::move(callback)), target(std::move(target)), exception(std::make_unique<Exception>(std::move(exception)))
{
}

StopQueryTask::StopQueryTask(QueryId queryId, std::weak_ptr<QueryCatalog> catalog, TaskCallback callback)
    : BaseTask(std::move(queryId), std::move(callback)), catalog(std::move(catalog))
{
}

StartQueryTask::StartQueryTask(
    QueryId queryId, std::unique_ptr<ExecutableQueryPlan> queryPlan, std::weak_ptr<QueryCatalog> catalog, TaskCallback callback)
    : BaseTask(std::move(queryId), std::move(callback)), queryPlan(std::move(queryPlan)), catalog(std::move(catalog))
{
}

PipelineCallbackTask::PipelineCallbackTask(
    const std::shared_ptr<RunningQueryPlanNode>& pipeline, std::function<void(PipelineExecutionContext&)> function)
    : BaseTask(pipeline->queryId, TaskCallback{})
    , pipeline(pipeline)
    , function(std::make_unique<std::function<void(PipelineExecutionContext&)>>(std::move(function)))
{
}

static_assert(sizeof(PipelineCallbackTask) <= sizeof(WorkTask), "A pipeline callback must not grow the task queue's slots");

PendingPipelineStopTask::PendingPipelineStopTask(
    QueryId queryId, std::shared_ptr<RunningQueryPlanNode> pipeline, size_t attempts, TaskCallback callback)
    : BaseTask(std::move(queryId), std::move(callback)), attempts(attempts), pipeline(std::move(pipeline))
{
}

void succeedTask(Task& task)
{
    std::visit([](auto& specificTask) { return specificTask.succeed(); }, task);
}

void completeTask(Task& task)
{
    std::visit([](auto& specificTask) { return specificTask.complete(); }, task);
}

void failTask(Task& task, Exception exception)
{
    std::visit([&exception](auto& specificTask) { return specificTask.fail(std::move(exception)); }, task);
}

}
