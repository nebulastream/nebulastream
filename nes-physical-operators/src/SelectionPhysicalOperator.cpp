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

#include <SelectionPhysicalOperator.hpp>

#include <optional>
#include <string>
#include <utility>
#include <Interface/Record.hpp>
#include <nautilus/control_flow.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

void SelectionPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    /// evaluate function and call child operator if function is valid
    nautilus::If(
        function.execute(record, ctx.pipelineMemoryProvider.arena).isTrue(),
        [&]
        {
            /// The child operators may write to the record. A value that they create in this arm must not outlive the arm, but the record does.
            auto selectedRecord = record;
            executeChild(ctx, selectedRecord);
        });
}

std::optional<PhysicalOperator> SelectionPhysicalOperator::getChild() const
{
    return child;
}

void SelectionPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

std::string SelectionPhysicalOperator::describe() const
{
    return function.describe();
}

}
