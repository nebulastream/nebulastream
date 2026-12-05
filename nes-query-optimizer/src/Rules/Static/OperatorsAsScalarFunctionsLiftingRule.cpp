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

#include <Rules/Static/OperatorsAsScalarFunctionsLiftingRule.hpp>

#include <algorithm>
#include <cstddef>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <typeindex>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/ModelLogicalFunction.hpp>
#include <Functions/OperatorAsScalarLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/AnonymousSinkLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Barriers/SemanticAnalysisBarrier.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Rules/Semantic/CalcTargetOrderRule.hpp>
#include <Rules/Semantic/TypeInferenceRule.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>
#include <OperatorsAsScalarFunctionsRegistry.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> OperatorsAsScalarFunctionsLiftingRule::needs() const
{
    return {typeid(TypeInferenceRule), typeid(CalcTargetOrderRule)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> OperatorsAsScalarFunctionsLiftingRule::neededBy() const
{
    return {typeid(SemanticAnalysisBarrier)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> OperatorsAsScalarFunctionsLiftingRule::wants() const
{
    /// In particular, never depend on a pushdown: those require SemanticAnalysisBarrier.
    return {};
}

namespace
{
using UnboundProjection = ProjectionLogicalOperator::UnboundProjection;
/// Parser/inference desugaring (IN/BETWEEN/IS NAN) shares one operator-call DAG node
/// across several expression edges. Resolve shared pointer references to one produced field only
/// within their evaluation region, never by expression structure, arguments, types or text, and
/// never across clauses/operators.
using RegionOutputs = std::unordered_map<TypedLogicalFunction<OperatorAsScalarLogicalFunction>, Identifier>;

bool containsOperatorAsScalar(const LogicalFunction& function)
{
    return std::ranges::any_of(
        BFSRange(function), [](const LogicalFunction& node) { return node.tryGetAs<OperatorAsScalarLogicalFunction>().has_value(); });
}

bool isPlainArgument(const LogicalFunction& argument)
{
    return argument.tryGetAs<FieldAccessLogicalFunction>().has_value() || argument.tryGetAs<ConstantValueLogicalFunction>().has_value()
        || argument.tryGetAs<ModelLogicalFunction>().has_value();
}

FieldAccessLogicalFunction accessOutput(const LogicalOperator& op, const Identifier& name)
{
    const auto field = op.getOutputSchema()[name];
    INVARIANT(field.has_value(), "normalized operator input must produce field {}", name);
    return FieldAccessLogicalFunction{field.value()};
}

struct OrderedOperator
{
    LogicalOperator op;
    Schema<Field, Ordered> order;
};

OrderedOperator withCalculatedOrder(LogicalOperator op, const Schema<Field, Ordered>& childOrder)
{
    auto order = CalcTargetOrderRule::calculateOutputOrder(op, childOrder);
    return {.op = std::move(op), .order = std::move(order)};
}

class OperatorsAsScalarFunctionsNormalizer
{
public:
    using Visitor = PlanVisitor<std::monostate, std::monostate, Schema<Field, Ordered>>;

    explicit OperatorsAsScalarFunctionsNormalizer(std::set<std::string> names) : names(std::move(names)) { }

    Visitor::UpResult normalize(
        const LogicalOperator& original,
        const std::vector<LogicalOperator>& children,
        const std::unordered_map<LogicalOperator, Schema<Field, Ordered>>& childOrders)
    {
        auto current = original.withChildren(children);
        if (const auto projection = current.tryGetAs<ProjectionLogicalOperator>())
        {
            const auto entries = projection.value()->getProjections();
            if (std::ranges::none_of(entries, [](const auto& entry) { return containsOperatorAsScalar(entry.second); }))
            {
                return {current, CalcTargetOrderRule::calculateOutputOrder(current, childOrders)};
            }
            OrderedOperator input{.op = projection.value()->getChild(), .order = childOrders.at(projection.value()->getChild())};
            /// Snapshot before appending helpers, not after rewriting any expression.
            const auto visible = input.order;
            RegionOutputs regionOutputs;
            std::vector<UnboundProjection> rewritten;
            if (projection.value()->hasAsterisk())
            {
                for (const auto& field : visible)
                {
                    rewritten.emplace_back(field.getLastName(), accessOutput(input.op, field.getLastName()));
                }
            }
            for (const auto& [field, expression] : entries)
            {
                rewritten.emplace_back(field.getLastName(), rewrite(expression, input, regionOutputs, field.getLastName()));
            }
            auto result = ProjectionLogicalOperator::create(input.op, rewritten, ProjectionLogicalOperator::Asterisk{false})
                              .withTraitSet(current.getTraitSet());
            return {result, CalcTargetOrderRule::calculateOutputOrder(result, input.order)};
        }
        if (const auto selection = current.tryGetAs<SelectionLogicalOperator>();
            selection && containsOperatorAsScalar(selection.value()->getPredicate()))
        {
            OrderedOperator input{.op = selection.value()->getChild(), .order = childOrders.at(selection.value()->getChild())};
            const auto visible = input.order;
            RegionOutputs regionOutputs;
            const auto predicate = rewrite(selection.value()->getPredicate(), input, regionOutputs);
            const auto filtered = withCalculatedOrder(
                SelectionLogicalOperator::create(input.op, predicate).withTraitSet(current.getTraitSet()), input.order);
            std::vector<UnboundProjection> restored;
            for (const auto& field : visible)
            {
                restored.emplace_back(field.getLastName(), accessOutput(filtered.op, field.getLastName()));
            }
            auto result = ProjectionLogicalOperator::create(filtered.op, restored, ProjectionLogicalOperator::Asterisk{false});
            return {result, CalcTargetOrderRule::calculateOutputOrder(result, filtered.order)};
        }
        if (const auto configured = findOperatorAsScalarFunction(current))
        {
            /// PlanVisitor visits each original DAG node once, even with multiple parents.
            /// Newly emitted operators are not revisited during this pass.
            const auto visible = CalcTargetOrderRule::calculateOutputOrder(current, childOrders);
            OrderedOperator input{.op = current.getChildren().at(0), .order = childOrders.at(current.getChildren().at(0))};
            RegionOutputs regionOutputs;
            std::vector<LogicalFunction> arguments;
            bool changed = false;
            for (const auto& argument : configured->arguments)
            {
                changed |= containsOperatorAsScalar(argument) || !isPlainArgument(argument);
                arguments.push_back(materialize(rewrite(argument, input, regionOutputs), input));
            }
            if (!changed)
            {
                /// Already normalized: do not add another restoring projection on later passes.
                return {current, visible};
            }
            const auto normalized = withCalculatedOrder(
                configured->definition.createOperator(input.op, arguments).withTraitSet(current.getTraitSet()), input.order);
            std::vector<UnboundProjection> restored;
            for (const auto& field : visible)
            {
                restored.emplace_back(field.getLastName(), accessOutput(normalized.op, field.getLastName()));
            }
            auto result = ProjectionLogicalOperator::create(normalized.op, restored, ProjectionLogicalOperator::Asterisk{false});
            return {result, CalcTargetOrderRule::calculateOutputOrder(result, normalized.order)};
        }
        /// These are the other operator APIs exposing arbitrary scalar expressions. Window
        /// grouping, aggregation inputs and time characteristics are field-only APIs.
        if (const auto join = current.tryGetAs<JoinLogicalOperator>())
        {
            rejectUnsupported(join.value()->getJoinFunction(), "join predicate");
        }
        if (const auto watermark = current.tryGetAs<EventTimeWatermarkAssignerLogicalOperator>())
        {
            rejectUnsupported(watermark.value()->getOnField(), "watermark expression");
        }
        return {current, CalcTargetOrderRule::calculateOutputOrder(current, childOrders)};
    }

private:
    size_t counter = 0;
    std::set<std::string> names;
    /// Compare only instance identity (pointer equality), never expression structure or arguments.
    std::unordered_set<TypedLogicalFunction<OperatorAsScalarLogicalFunction>> seenCalls;

    static void rejectUnsupported(const LogicalFunction& expression, std::string_view context)
    {
        if (containsOperatorAsScalar(expression))
        {
            throw InvalidQuerySyntax("Operator function calls are unsupported in {}", context);
        }
    }

    Identifier freshName(std::string_view kind)
    {
        while (true)
        {
            auto name = Identifier::parse(fmt::format("__operator_{}_{}", kind, counter++));
            if (names.insert(name.asCanonicalString()).second)
            {
                return name;
            }
        }
    }

    LogicalFunction materialize(const LogicalFunction& argument, OrderedOperator& input)
    {
        if (isPlainArgument(argument))
        {
            return argument;
        }
        const auto name = freshName("arg");
        std::vector<UnboundProjection> projections;
        for (const auto& field : input.order)
        {
            projections.emplace_back(field.getLastName(), FieldAccessLogicalFunction{field});
        }
        projections.emplace_back(name, argument);
        input = withCalculatedOrder(
            ProjectionLogicalOperator::create(input.op, projections, ProjectionLogicalOperator::Asterisk{false}), input.order);
        return accessOutput(input.op, name);
    }

    OrderedOperator appendCall(
        const OperatorAsScalarLogicalFunction& call,
        std::vector<LogicalFunction> arguments,
        OrderedOperator input,
        const Identifier& resultName)
    {
        const auto originalFields = input.order;
        const auto declaredResultName = call.getOutputName();
        std::optional<Identifier> renamedInput;
        if (input.op.getOutputSchema().contains(declaredResultName))
        {
            /// Temporarily rename a colliding input with an ordinary projection. The
            /// operator still appends its declared result, and the projection below restores the input.
            renamedInput = freshName("input");
            std::vector<UnboundProjection> projections;
            for (const auto& field : originalFields)
            {
                const auto name = field.getLastName();
                projections.emplace_back(name == declaredResultName ? *renamedInput : name, FieldAccessLogicalFunction{field});
            }
            input = withCalculatedOrder(
                ProjectionLogicalOperator::create(input.op, std::move(projections), ProjectionLogicalOperator::Asterisk{false}),
                input.order);
            for (auto& argument : arguments)
            {
                if (const auto field = argument.tryGetAs<FieldAccessLogicalFunction>();
                    field && field.value()->getField().getLastName() == declaredResultName)
                {
                    argument = accessOutput(input.op, *renamedInput);
                }
            }
        }
        auto invocation = withCalculatedOrder(call.withChildren(arguments).toLogicalOperator(input.op), input.order);
        if (!renamedInput && resultName == declaredResultName)
        {
            return invocation;
        }
        std::vector<UnboundProjection> projections;
        for (const auto& field : originalFields)
        {
            const auto name = field.getLastName();
            const auto inputName = renamedInput && name == declaredResultName ? *renamedInput : name;
            projections.emplace_back(name, accessOutput(invocation.op, inputName));
        }
        projections.emplace_back(resultName, accessOutput(invocation.op, declaredResultName));
        return withCalculatedOrder(
            ProjectionLogicalOperator::create(invocation.op, std::move(projections), ProjectionLogicalOperator::Asterisk{false}),
            invocation.order);
    }

    LogicalFunction rewrite(
        const LogicalFunction& expression,
        OrderedOperator& input,
        RegionOutputs& regionOutputs,
        const std::optional<Identifier>& preferredResultName = std::nullopt)
    {
        /// CASE is lazy: hoisting any of its descendants would introduce eager effects.
        if (expression.getType() == "Conditional")
        {
            rejectUnsupported(expression, "conditional/lazy expressions");
            return expression;
        }
        const auto call = expression.tryGetAs<OperatorAsScalarLogicalFunction>();
        if (call)
        {
            if (const auto produced = regionOutputs.find(*call); produced != regionOutputs.end())
            {
                /// Resolve shared DAG references before visiting their children: a shared
                /// outer call must not execute or claim any nested calls again.
                return accessOutput(input.op, produced->second);
            }
            /// First encounter in this region must still be unique across the whole plan.
            if (!seenCalls.insert(*call).second)
            {
                throw InvalidQuerySyntax(
                    "Operator function normalization: reused call node across independent evaluation regions; share a named output field "
                    "instead");
            }
        }
        std::vector<LogicalFunction> arguments;
        for (const auto& child : expression.getChildren())
        {
            auto rewritten = rewrite(child, input, regionOutputs);
            /// NOLINTNEXTLINE(clang-analyzer-cplusplus.Move) each iteration constructs a fresh wrapper; only the non-call arm moves it
            arguments.push_back(call ? materialize(rewritten, input) : std::move(rewritten));
        }
        if (!call)
        {
            return expression.withChildren(arguments);
        }
        names.insert(call.value()->getOutputName().asCanonicalString());
        const auto outputName
            = preferredResultName && !input.op.getOutputSchema().contains(*preferredResultName) ? *preferredResultName : freshName("call");
        input = appendCall(call.value().get(), std::move(arguments), std::move(input), outputName);
        regionOutputs.emplace(*call, outputName);
        return accessOutput(input.op, outputName);
    }
};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
LogicalPlan OperatorsAsScalarFunctionsLiftingRule::apply(LogicalPlan queryPlan) const
{
    /// Occurrence tracking is pass-local: repeated normalization preserves existing invocations.
    auto reservedNames = [&queryPlan]()
    {
        std::set<std::string> names;
        PlanVisitor<> reserveNames{
            [&names](const LogicalOperator& op, const std::vector<LogicalOperator>&) -> PlanVisitor<>::UpResult
            {
                if (!op.tryGetAs<SinkLogicalOperator>() && !op.tryGetAs<AnonymousSinkLogicalOperator>())
                {
                    /// Scan the entire original plan before allocating anything, including aliases above calls.
                    for (const auto& field : op.getOutputSchema())
                    {
                        names.insert(field.getLastName().asCanonicalString());
                    }
                }
                return op;
            }};
        queryPlan = reserveNames.apply(std::move(queryPlan));
        return names;
    }();
    OperatorsAsScalarFunctionsNormalizer normalizer{std::move(reservedNames)};
    OperatorsAsScalarFunctionsNormalizer::Visitor visitor{
        [&normalizer](
            const LogicalOperator& op,
            const std::vector<LogicalOperator>& children,
            const std::unordered_map<LogicalOperator, Schema<Field, Ordered>>& childOrders)
            -> OperatorsAsScalarFunctionsNormalizer::Visitor::UpResult { return normalizer.normalize(op, children, childOrders); }};
    return visitor.apply(std::move(queryPlan));
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PlanRuleRegistryReturnType OperatorsAsScalarFunctionsLiftingRule::create(PlanRuleRegistryArguments)
{
    return OperatorsAsScalarFunctionsLiftingRule{};
}

}
