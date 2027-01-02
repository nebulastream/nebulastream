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

#include <optional>
#include <string>
#include <utility>
#include <vector>
#include <Functions/PhysicalFunction.hpp>
#include <Interface/Record.hpp>
#include <ExecutionContext.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

/// Passes a new record to its child that contains exactly the projected fields.
/// A chain of MapPhysicalOperators cannot replace this operator.
/// It writes into the record that it reads from, so in SELECT b AS a, a AS b the second function would read the result of the first one.
class ProjectionPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    /// All functions read from the input record.
    explicit ProjectionPhysicalOperator(std::vector<std::pair<Record::RecordFieldIdentifier, PhysicalFunction>> projections);

    [[nodiscard]] std::string describe() const override;
    void execute(ExecutionContext& ctx, Record& record) const override;

    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

private:
    std::vector<std::pair<Record::RecordFieldIdentifier, PhysicalFunction>> projections;
    std::optional<PhysicalOperator> child;
};

}
