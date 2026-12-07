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
#include <Interface/Record.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{
class UnionPhysicalOperator final : public PhysicalOperatorConcept
{
public:
    [[nodiscard]] std::string describe() const override;
    explicit UnionPhysicalOperator() = default;
    [[nodiscard]] std::optional<PhysicalOperator> getChild() const override;
    void setChild(PhysicalOperator child) override;

    void execute(ExecutionContext& ctx, Record& record) const override;

private:
    std::optional<PhysicalOperator> child;
};
}
