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

#include <Rules/Semantic/UDFResolutionRule.hpp>

#include <array>
#include <ranges>
#include <set>
#include <typeindex>
#include <utility>
#include <vector>

#include <Functions/LogicalFunction.hpp>
#include <Functions/UDFCallLogicalFunction.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/UDFLogicalOperator.hpp>
#include <Operators/Windows/Aggregations/UdfAggregationLogicalFunction.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Operators/Windows/WindowedAggregationLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Semantic/AnonymousSinkBindingRule.hpp>
#include <Rules/Semantic/InferModelResolutionRule.hpp>
#include <Rules/Semantic/LogicalSourceExpansionRule.hpp>
#include <Rules/Semantic/SinkBindingRule.hpp>
#include <Rules/Semantic/TypeInferenceRule.hpp>
#include <ErrorHandling.hpp>
#include <PlanRuleRegistry.hpp>
#include <UdfCatalog.hpp>

namespace NES
{

namespace
{
/// Recursively rewrite a function tree, resolving any UDFCall placeholder against the catalog.
LogicalFunction resolveUdfCalls(const LogicalFunction& function, const UdfCatalog& udfCatalog)
{
    auto newChildren = function.getChildren() | std::views::transform([&](const auto& child) { return resolveUdfCalls(child, udfCatalog); })
        | std::ranges::to<std::vector>();

    if (const auto udfCall = function.tryGetAs<UDFCallLogicalFunction>())
    {
        const auto& udfName = udfCall->get().getUdfName();
        if (!udfCatalog.hasUdf(udfName))
        {
            throw UnknownUdf("Unknown function: {}. It is neither a built-in function nor a registered UDF.", udfName);
        }
        auto descriptor = udfCatalog.load(udfName);
        if (descriptor.isTableFunction())
        {
            throw InvalidQuerySyntax(
                "Function {} RETURNS TABLE: call it in FROM over its input, e.g. FROM {}((SELECT ...)), not in an expression",
                udfName,
                udfName);
        }
        if (descriptor.isAggregateFunction())
        {
            throw InvalidQuerySyntax(
                "Function {} is an AGGREGATE FUNCTION: call it in the SELECT list of a windowed aggregation, over fields that are not "
                "grouping keys",
                udfName);
        }
        return LogicalFunction{UDFCallLogicalFunction{udfName, std::move(descriptor), std::move(newChildren)}};
    }
    return function.withChildren(newChildren);
}

LogicalOperator recur(const LogicalOperator& op, const UdfCatalog& udfCatalog)
{
    auto newChildren = op.getChildren() | std::views::transform([&](const auto& child) { return recur(child, udfCatalog); })
        | std::ranges::to<std::vector>();

    /// A table-valued UDF in FROM: attach the catalog's descriptor and infer the schema, as this rule does for the operators
    /// it rebuilds above (their constructors read the schema of their child); the child was rebuilt with its schema before.
    if (const auto tableUdf = op.tryGetAs<UDFLogicalOperator>(); tableUdf.has_value() && !newChildren.empty())
    {
        const auto& udfName = tableUdf->get().getUdfName();
        if (!udfCatalog.hasUdf(udfName))
        {
            throw UnknownUdf("Unknown table-valued function: {}. It is not a registered UDF.", udfName);
        }
        auto descriptor = udfCatalog.load(udfName);
        if (!descriptor.isTableFunction())
        {
            throw InvalidQuerySyntax("Function {} is scalar: only a function that RETURNS TABLE can be used in FROM", udfName);
        }
        return LogicalOperator{TypedLogicalOperator<UDFLogicalOperator>{std::move(descriptor), newChildren.front()}}.withTraitSet(
            tableUdf->get().getTraitSet());
    }
    /// Match the concrete operator type on the original `op` (as InferModelResolutionRule does);
    /// op.withChildren() re-wraps and loses the type for tryGetAs. Rebuild with the resolved children.
    if (const auto selection = op.tryGetAs<SelectionLogicalOperator>(); selection.has_value() && !newChildren.empty())
    {
        auto predicate = resolveUdfCalls(selection->get().getPredicate(), udfCatalog);
        return SelectionLogicalOperator::create(newChildren.front(), std::move(predicate))
            .get()
            .withTraitSet(selection->get().getTraitSet());
    }
    if (const auto projection = op.tryGetAs<ProjectionLogicalOperator>(); projection.has_value() && !newChildren.empty())
    {
        std::vector<ProjectionLogicalOperator::UnboundProjection> newProjections;
        for (const auto& [identifier, function] : projection->get().getUnboundProjections())
        {
            newProjections.emplace_back(identifier, resolveUdfCalls(function, udfCatalog));
        }
        return ProjectionLogicalOperator::create(
                   newChildren.front(), std::move(newProjections), ProjectionLogicalOperator::Asterisk{projection->get().hasAsterisk()})
            .get()
            .withTraitSet(projection->get().getTraitSet());
    }
    /// An aggregate UDF call in a windowed aggregation: attach the catalog's descriptor.
    if (const auto windowed = op.tryGetAs<WindowedAggregationLogicalOperator>(); windowed.has_value() && !newChildren.empty())
    {
        auto aggregations = windowed->get().getWindowAggregation();
        for (auto& aggregation : aggregations)
        {
            const auto udfAggregation = aggregation.function.tryGetAs<UdfAggregationLogicalFunction>();
            if (!udfAggregation.has_value())
            {
                continue;
            }
            const auto& udfName = udfAggregation->get().getUdfName();
            if (!udfCatalog.hasUdf(udfName))
            {
                throw UnknownUdf("Unknown function: {}. It is neither a built-in function nor a registered UDF.", udfName);
            }
            auto descriptor = udfCatalog.load(udfName);
            if (!descriptor.isAggregateFunction())
            {
                throw InvalidQuerySyntax(
                    "Function {} is not an aggregate function, but its arguments are neither grouping keys nor aggregation results; "
                    "create it with CREATE AGGREGATE FUNCTION to aggregate them",
                    udfName);
            }
            aggregation.function = udfAggregation->get().withDescriptor(std::move(descriptor));
        }
        return WindowedAggregationLogicalOperator::create(
                   newChildren.front(),
                   windowed->get().getGroupingKeysWithName(),
                   std::move(aggregations),
                   windowed->get().getWindowType(),
                   windowed->get().getCharacteristic())
            .get()
            .withTraitSet(windowed->get().getTraitSet());
    }
    if (const auto join = op.tryGetAs<JoinLogicalOperator>(); join.has_value() && newChildren.size() == 2)
    {
        auto predicate = resolveUdfCalls(join->get().getJoinFunction(), udfCatalog);
        return JoinLogicalOperator::create(
                   std::array{newChildren.front(), newChildren.back()},
                   std::move(predicate),
                   join->get().getWindowType(),
                   join->get().getJoinType(),
                   join->get().getJoinTimeCharacteristics())
            .get()
            .withTraitSet(join->get().getTraitSet());
    }
    return op.withChildren(std::move(newChildren));
}
}

LogicalPlan UDFResolutionRule::apply(const LogicalPlan& queryPlan) const
{
    PRECONDITION(queryPlan.getRootOperators().size() == 1, "Query plan must have exactly one root operator");
    return queryPlan.withRootOperators({recur(queryPlan.getRootOperators().front(), *udfCatalog)});
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> UDFResolutionRule::needs() const
{
    return {
        typeid(LogicalSourceExpansionRule), typeid(SinkBindingRule), typeid(AnonymousSinkBindingRule), typeid(InferModelResolutionRule)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> UDFResolutionRule::neededBy() const
{
    return {typeid(TypeInferenceRule)};
}

bool UDFResolutionRule::operator==(const UDFResolutionRule& other) const
{
    return udfCatalog == other.udfCatalog;
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PlanRuleRegistryReturnType UDFResolutionRule::create(PlanRuleRegistryArguments arguments)
{
    return UDFResolutionRule{arguments.udfCatalog};
}

}
