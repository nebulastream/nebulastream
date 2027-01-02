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

#include <Rules/Static/DecideFieldMappings.hpp>

#include <set>
#include <string_view>
#include <typeindex>
#include <typeinfo>
#include <unordered_map>
#include <utility>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Barriers/FixedPlanStructureBarrier.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <ErrorHandling.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

namespace
{
PlanVisitor<>::UpResult decideFieldMappings(const LogicalOperator& logicalOperator, const std::vector<LogicalOperator>& children)
{
    /// A sink has no output fields, so its mapping is empty.
    std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier> mapping;
    if (not logicalOperator.tryGetAs<SinkLogicalOperator>().has_value())
    {
        for (const auto& field : logicalOperator->getOutputSchema())
        {
            const auto [_, success] = mapping.try_emplace(field.unbound(), field.getLastName());
            PRECONDITION(success, "Duplicate field name in output schema");
        }
    }

    FieldMappingTrait fieldMappingTrait{std::move(mapping)};
    auto traitSet = logicalOperator->getTraitSet();
    const auto success = tryInsert(traitSet, std::move(fieldMappingTrait));
    /// If there is a good reason why we would want to run this multiple times we can also disable this check and replace the trait instance.
    PRECONDITION(success, "Field mapping trait already set");
    return logicalOperator.withTraitSet(std::move(traitSet)).withChildren(children);
}
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
LogicalPlan DecideFieldMappings::apply(const LogicalPlan& queryPlan) const
{
    PlanVisitor<> visitor{decideFieldMappings};

    return visitor.apply(queryPlan);
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> DecideFieldMappings::needs() const
{
    return {typeid(FixedPlanStructureBarrier)};
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PlanRuleRegistryReturnType DecideFieldMappings::create(PlanRuleRegistryArguments)
{
    return DecideFieldMappings{};
}

}
