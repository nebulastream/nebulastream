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
#include <Watermark/EventTimeWatermarkAssignerPhysicalOperator.hpp>

#include <memory>
#include <optional>
#include <utility>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Interface/TimestampRef.hpp>
#include <Time/Timestamp.hpp>
#include <Watermark/TimeFunction.hpp>
#include <CompilationContext.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

EventTimeWatermarkAssignerPhysicalOperator::EventTimeWatermarkAssignerPhysicalOperator(EventTimeFunction timeFunction)
    : timeFunction(std::move(timeFunction)) { };

void EventTimeWatermarkAssignerPhysicalOperator::setup(ExecutionContext&, CompilationContext& compilationContext) const
{
    timeFunction.setup(compilationContext);
}

void EventTimeWatermarkAssignerPhysicalOperator::open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    /// The assigner defines event time for the operators after it: the watermark comes from its own field only. Buffers from
    /// sources carry no watermark; a buffer after a join with a TIME clause carries the watermark of that clause's time field,
    /// which may measure another time (e.g. tracking time, where the window after it groups by frame number). Only the end of
    /// the stream (infinity) passes through.
    if (executionCtx.watermarkTs != nautilus::val<Timestamp>(Timestamp(Timestamp::INFINITE_VALUE)))
    {
        executionCtx.watermarkTs = nautilus::val<Timestamp>(Timestamp(Timestamp::INITIAL_VALUE));
    }
    openChild(executionCtx, recordBuffer);
    timeFunction.open(executionCtx, recordBuffer);
}

void EventTimeWatermarkAssignerPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    const auto tsField = timeFunction.getTs(ctx, record);
    if (tsField > ctx.watermarkTs)
    {
        ctx.watermarkTs = tsField;
    }
    /// call next operator
    executeChild(ctx, record);
}

void EventTimeWatermarkAssignerPhysicalOperator::close(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    PhysicalOperatorConcept::close(executionCtx, recordBuffer);
}

std::optional<PhysicalOperator> EventTimeWatermarkAssignerPhysicalOperator::getChild() const
{
    return child;
}

void EventTimeWatermarkAssignerPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

}
