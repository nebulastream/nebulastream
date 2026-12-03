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

#include <set>
#include <string_view>
#include <typeindex>

#include <Plans/LogicalPlan.hpp>
#include <Rules/Rule.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

class ValidateStreamTableJoinInputsRule
{
public:
    static constexpr std::string_view NAME = "ValidateStreamTableJoinInputsRule";

    static PlanRuleRegistryReturnType create(const PlanRuleRegistryArguments&);
    [[nodiscard]] static LogicalPlan apply(LogicalPlan plan);
    [[nodiscard]] static std::set<std::type_index> needs();
    [[nodiscard]] static std::set<std::type_index> neededBy();
};

static_assert(RuleConcept<ValidateStreamTableJoinInputsRule, LogicalPlan>);
}
