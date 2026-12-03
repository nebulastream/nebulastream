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

#include <Rules/Semantic/ValidateStreamTableJoinInputsRule.hpp>

#include <set>
#include <typeindex>

#include <Iterators/BFSIterator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/StreamTableJoinLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Barriers/SemanticAnalysisBarrier.hpp>
#include <Rules/Semantic/AnonymousSourceBindingRule.hpp>
#include <Rules/Semantic/LogicalSourceExpansionRule.hpp>
#include <Sources/SourceBoundedness.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <ErrorHandling.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

namespace
{

void requireBounded(const LogicalOperator& op)
{
    const auto children = op.getChildren();
    if (const auto source = op.tryGetAs<SourceDescriptorLogicalOperator>())
    {
        const auto descriptor = source.value()->getSourceDescriptor();
        const auto& type = descriptor.getSourceType();
        const auto boundedness = descriptor.getBoundedness();
        if (boundedness != SourceBoundedness::Bounded)
        {
            throw UnsupportedQuery(
                "JOIN TABLE requires a bounded right input: source {} (connector {}) {}",
                descriptor.getLogicalSourceName().value_or(type),
                type,
                boundedness == SourceBoundedness::Unbounded ? "is unbounded" : "has no boundedness guarantee");
        }
    }
    else if (
        children.empty()
        || !(
            op.tryGetAs<ProjectionLogicalOperator>() || op.tryGetAs<SelectionLogicalOperator>() || op.tryGetAs<UnionLogicalOperator>()
            || op.tryGetAs<StreamTableJoinLogicalOperator>()))
    {
        throw UnsupportedQuery("JOIN TABLE requires a bounded right input: boundedness of operator {} is unknown", op.getName());
    }

    for (const auto& child : children)
    {
        requireBounded(child);
    }
}

}

LogicalPlan ValidateStreamTableJoinInputsRule::apply(LogicalPlan plan)
{
    for (const auto& root : plan.getRootOperators())
    {
        for (const auto& op : BFSRange(root))
        {
            if (const auto join = op.tryGetAs<StreamTableJoinLogicalOperator>())
            {
                requireBounded(join.value()->getBothChildren().at(1));
            }
        }
    }
    return plan;
}

std::set<std::type_index> ValidateStreamTableJoinInputsRule::needs()
{
    return {typeid(LogicalSourceExpansionRule), typeid(AnonymousSourceBindingRule)};
}

std::set<std::type_index> ValidateStreamTableJoinInputsRule::neededBy()
{
    return {typeid(SemanticAnalysisBarrier)};
}

PlanRuleRegistryReturnType ValidateStreamTableJoinInputsRule::create(const PlanRuleRegistryArguments&)
{
    return ValidateStreamTableJoinInputsRule{};
}

}
