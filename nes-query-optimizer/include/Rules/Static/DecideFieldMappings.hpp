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
#include <typeinfo>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Plans/LogicalPlan.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

/// Sets the FieldMappingTrait, which gives each output field of an operator its name in the physical schema and in the records.
/// The physical name is always the last name of the field.
/// A projection that writes to the name of a field that it reads needs no other name, because ProjectionPhysicalOperator writes to a new record.
class DecideFieldMappings
{
public:
    static PlanRuleRegistryReturnType create(PlanRuleRegistryArguments arguments);
    explicit DecideFieldMappings() = default;

    static constexpr std::string_view NAME = "DecideFieldMappings";

    [[nodiscard]] LogicalPlan apply(const LogicalPlan& queryPlan) const;
    [[nodiscard]] std::set<std::type_index> needs() const;
};
}
