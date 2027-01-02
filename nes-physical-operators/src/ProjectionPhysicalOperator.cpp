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
#include <ProjectionPhysicalOperator.hpp>

#include <cstddef>
#include <optional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <ExecutionContext.hpp>
#include <PhysicalOperator.hpp>
#include <static.hpp>

namespace NES
{

ProjectionPhysicalOperator::ProjectionPhysicalOperator(std::vector<std::pair<Record::RecordFieldIdentifier, PhysicalFunction>> projections)
    : projections(std::move(projections))
{
}

void ProjectionPhysicalOperator::execute(ExecutionContext& ctx, Record& record) const
{
    Record outputRecord;
    for (nautilus::static_val<size_t> i = 0; i < projections.size(); ++i)
    {
        const auto& [field, function] = projections.at(i);
        outputRecord.write(field, function.execute(record, ctx.pipelineMemoryProvider.arena));
    }
    executeChild(ctx, outputRecord);
}

std::optional<PhysicalOperator> ProjectionPhysicalOperator::getChild() const
{
    return child;
}

void ProjectionPhysicalOperator::setChild(PhysicalOperator child)
{
    this->child = std::move(child);
}

std::string ProjectionPhysicalOperator::describe() const
{
    const auto descriptions = projections
        | std::views::transform(
                                  [](const auto& projection)
                                  {
                                      const auto function = projection.second.describe();
                                      const auto field = fmt::format("{}", projection.first);
                                      return function == field ? field : fmt::format("{} as {}", function, field);
                                  });
    return fmt::format("{}", fmt::join(descriptions, ", "));
}

}
