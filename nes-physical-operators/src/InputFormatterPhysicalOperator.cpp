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

#include <InputFormatterPhysicalOperator.hpp>

#include <memory>
#include <optional>
#include <utility>

#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <ExecutionContext.hpp>
#include <InputFormatter.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

InputFormatterPhysicalOperator::InputFormatterPhysicalOperator(std::shared_ptr<InputFormatter> inputFormatter)
    : inputFormatter(std::move(inputFormatter))
{
}

void InputFormatterPhysicalOperator::open(ExecutionContext& executionCtx, RecordBuffer& recordBuffer) const
{
    /// The records keep the metadata of the raw buffer.
    executionCtx.watermarkTs = recordBuffer.getWatermarkTs();
    executionCtx.originId = recordBuffer.getOriginId();
    executionCtx.currentTs = recordBuffer.getCreatingTs();
    executionCtx.sequenceNumber = recordBuffer.getSequenceNumber();
    executionCtx.chunkNumber = recordBuffer.getChunkNumber();
    executionCtx.lastChunk = recordBuffer.isLastChunk();

    if (not inputFormatter->indexBuffer(recordBuffer, executionCtx.pipelineMemoryProvider.arena))
    {
        executionCtx.setOpenReturnState(OpenReturnState::REPEAT);
        return;
    }

    openChild(executionCtx, recordBuffer);
    const auto executeChildLambda = [this](ExecutionContext& executionCtx, Record& record) { executeChild(executionCtx, record); };
    inputFormatter->readBuffer(executionCtx, recordBuffer, executeChildLambda);
}

std::optional<PhysicalOperator> InputFormatterPhysicalOperator::getChild() const
{
    return child;
}

void InputFormatterPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

}
