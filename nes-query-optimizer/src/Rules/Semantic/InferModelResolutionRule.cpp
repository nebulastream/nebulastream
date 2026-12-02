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

#include <Rules/Semantic/InferModelResolutionRule.hpp>

#include <cstddef>
#include <memory>
#include <optional>
#include <ranges>
#include <set>
#include <string>
#include <string_view>
#include <typeindex>
#include <typeinfo>
#include <unordered_map>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/ModelLogicalFunction.hpp>
#include <Functions/OperatorCallLogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/InferModelNameLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Barriers/SemanticAnalysisBarrier.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Rules/Semantic/AnonymousSinkBindingRule.hpp>
#include <Rules/Semantic/LogicalSourceExpansionRule.hpp>
#include <Rules/Semantic/SinkBindingRule.hpp>
#include <Rules/Semantic/TypeInferenceRule.hpp>
#include <Util/PlanRenderer.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <ModelCatalog.hpp>
#include <OperatorFunctionRegistry.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{
namespace
{
RegisteredModel resolveModelArgument(const LogicalFunction& argument, const std::shared_ptr<const ModelCatalog>& modelCatalog)
{
    if (const auto resolved = argument.tryGetAs<ModelLogicalFunction>())
    {
        return resolved.value()->getModel();
    }
    PRECONDITION(modelCatalog != nullptr, "ModelCatalog is required to resolve INFER_MODEL");

    if (const auto unbound = argument.tryGetAs<UnboundFieldAccessLogicalFunction>())
    {
        const auto modelName = unbound.value()->getFieldName().asCanonicalString();
        if (!modelCatalog->hasModel(modelName))
        {
            throw UnknownModelName("Model '{}' is not registered", modelName);
        }
        return modelCatalog->load(modelName);
    }

    if (const auto constant = argument.tryGetAs<ConstantValueLogicalFunction>())
    {
        const auto dataType = constant.value()->getDataType();
        const auto rawValue = constant.value()->getConstantValue();
        std::optional<std::string> literalName;
        if (dataType.isType(DataType::Type::UNDEFINED) && rawValue.size() >= 2U && rawValue.front() == '\'' && rawValue.back() == '\'')
        {
            literalName = rawValue.substr(1U, rawValue.size() - 2U);
        }
        else if (dataType.isType(DataType::Type::VARSIZED) && !dataType.nullable)
        {
            literalName = rawValue;
        }
        if (literalName.has_value())
        {
            if (modelCatalog->hasModel(*literalName))
            {
                return modelCatalog->load(*literalName);
            }
            if (const auto parsed = Identifier::tryParse(*literalName); parsed && modelCatalog->hasModel(parsed->asCanonicalString()))
            {
                return modelCatalog->load(parsed->asCanonicalString());
            }
            throw UnknownModelName("Model '{}' is not registered", *literalName);
        }
    }

    throw InvalidQuerySyntax("INFER_MODEL first argument must be a model name, got '{}'", argument.explain(ExplainVerbosity::Short));
}

LogicalFunction resolveExpression(
    const LogicalFunction& function,
    const std::shared_ptr<const ModelCatalog>& modelCatalog,
    std::unordered_map<LogicalFunction, LogicalFunction>& memo)
{
    if (const auto cached = memo.find(function); cached != memo.end())
    {
        return cached->second;
    }

    if (const auto call = function.tryGetAs<OperatorCallLogicalFunction>(); call && call.value()->getFunctionName() == "INFER_MODEL")
    {
        const auto& args = call.value()->getArguments();
        if (args.empty())
        {
            throw InvalidQuerySyntax("INFER_MODEL requires a model name argument");
        }
        const auto model = resolveModelArgument(args.front(), modelCatalog);
        if (model.getSchema().outputs.size() != 1U)
        {
            throw InvalidQuerySyntax(
                "Model '{}' has {} output fields; scalar INFER_MODEL requires a model with exactly 1 output field",
                model.getName(),
                model.getSchema().outputs.size());
        }
        if (args.size() - 1U != model.getSchema().inputs.size())
        {
            throw InvalidQuerySyntax(
                "Model '{}' expects {} input arguments, got {}", model.getName(), model.getSchema().inputs.size(), args.size() - 1U);
        }

        const bool wasAlreadyResolved = args.front().tryGetAs<ModelLogicalFunction>().has_value();
        std::vector<LogicalFunction> resolvedArgs;
        resolvedArgs.reserve(args.size());
        resolvedArgs.push_back(wasAlreadyResolved ? args.front() : LogicalFunction{ModelLogicalFunction{model}});
        bool changed = !wasAlreadyResolved;
        for (size_t i = 1U; i < args.size(); ++i)
        {
            auto resolvedArg = resolveExpression(args.at(i), modelCatalog, memo);
            changed |= (resolvedArg != args.at(i));
            resolvedArgs.push_back(std::move(resolvedArg));
        }

        LogicalFunction resolved
            = changed ? LogicalFunction{OperatorCallLogicalFunction{call.value()->getFunctionName(), std::move(resolvedArgs)}} : function;
        memo.emplace(function, resolved);
        return resolved;
    }

    const auto children = function.getChildren();
    if (children.empty())
    {
        memo.emplace(function, function);
        return function;
    }
    std::vector<LogicalFunction> resolvedChildren;
    resolvedChildren.reserve(children.size());
    bool changed = false;
    for (const auto& child : children)
    {
        auto resolvedChild = resolveExpression(child, modelCatalog, memo);
        changed |= (resolvedChild != child);
        resolvedChildren.push_back(std::move(resolvedChild));
    }
    LogicalFunction resolved = changed ? LogicalFunction{function.withChildren(resolvedChildren)} : function;
    memo.emplace(function, resolved);
    return resolved;
}
}

LogicalPlan InferModelResolutionRule::apply(const LogicalPlan& queryPlan) const
{
    PlanVisitor<> visitor{
        [this](const LogicalOperator& op, std::vector<LogicalOperator> children) -> PlanVisitor<>::UpResult
        {
            if (const auto inferModelName = op.tryGetAs<InferModelNameLogicalOperator>())
            {
                const auto& modelName = inferModelName->get().getModelName();
                if (!modelCatalog->hasModel(modelName))
                {
                    throw UnknownModelName("Model '{}' is not registered", modelName);
                }
                PRECONDITION(
                    std::ranges::size(children) == 1,
                    "Expected InferModelName Logical Operator to have one child, but has {}",
                    std::ranges::size(children));
                return LogicalOperator{
                    TypedLogicalOperator<InferModelLogicalOperator>{modelCatalog->load(modelName), std::move(children.at(0))}};
            }

            std::unordered_map<LogicalFunction, LogicalFunction> memo;
            if (const auto projection = op.tryGetAs<ProjectionLogicalOperator>())
            {
                PRECONDITION(children.size() == 1U, "Expected ProjectionLogicalOperator to have one child");
                const auto& entries = projection.value()->getUnboundProjections();
                std::vector<ProjectionLogicalOperator::UnboundProjection> rewritten;
                rewritten.reserve(entries.size());
                bool changed = false;
                for (const auto& [name, expression] : entries)
                {
                    auto rewrittenExpr = resolveExpression(expression, modelCatalog, memo);
                    auto outputName = name;
                    if (const auto unresolvedCall = expression.tryGetAs<OperatorCallLogicalFunction>(); unresolvedCall
                        && !unresolvedCall.value()->tryGetOutputName().has_value()
                        && name.asCanonicalString().starts_with("__OPERATOR_OUTPUT_"))
                    {
                        outputName = rewrittenExpr.getAs<OperatorCallLogicalFunction>()->getOutputName();
                    }
                    changed |= (outputName != name) || (rewrittenExpr != expression);
                    rewritten.emplace_back(std::move(outputName), std::move(rewrittenExpr));
                }
                if (changed)
                {
                    return LogicalOperator{ProjectionLogicalOperator::create(
                                               std::move(children.at(0)),
                                               std::move(rewritten),
                                               ProjectionLogicalOperator::Asterisk{projection.value()->hasAsterisk()})
                                               .withTraitSet(op.getTraitSet())};
                }
            }
            else if (const auto selection = op.tryGetAs<SelectionLogicalOperator>())
            {
                PRECONDITION(children.size() == 1U, "Expected SelectionLogicalOperator to have one child");
                const auto predicate = selection.value()->getPredicate();
                auto rewrittenPredicate = resolveExpression(predicate, modelCatalog, memo);
                if (rewrittenPredicate != predicate)
                {
                    return LogicalOperator{SelectionLogicalOperator::create(std::move(children.at(0)), std::move(rewrittenPredicate))
                                               .withTraitSet(op.getTraitSet())};
                }
            }
            else if (const auto join = op.tryGetAs<JoinLogicalOperator>())
            {
                PRECONDITION(children.size() == 2U, "Expected JoinLogicalOperator to have two children");
                const auto joinFunction = join.value()->getJoinFunction();
                auto rewrittenJoinFunction = resolveExpression(joinFunction, modelCatalog, memo);
                if (rewrittenJoinFunction != joinFunction)
                {
                    return LogicalOperator{JoinLogicalOperator::create(
                                               {std::move(children.at(0)), std::move(children.at(1))},
                                               std::move(rewrittenJoinFunction),
                                               join.value()->getWindowType(),
                                               join.value()->getJoinType(),
                                               join.value()->getJoinTimeCharacteristics())
                                               .withTraitSet(op.getTraitSet())};
                }
            }
            else if (const auto watermark = op.tryGetAs<EventTimeWatermarkAssignerLogicalOperator>())
            {
                PRECONDITION(children.size() == 1U, "Expected EventTimeWatermarkAssignerLogicalOperator to have one child");
                const auto onField = watermark.value()->getOnField();
                auto rewrittenOnField = resolveExpression(onField, modelCatalog, memo);
                if (rewrittenOnField != onField)
                {
                    return LogicalOperator{EventTimeWatermarkAssignerLogicalOperator::create(
                                               std::move(children.at(0)), std::move(rewrittenOnField), watermark.value()->getUnit())
                                               .withTraitSet(op.getTraitSet())};
                }
            }
            else if (const auto configured = findOperatorFunction(op))
            {
                PRECONDITION(children.size() == 1U, "Expected operator function '{}' to have one child", configured->first);
                std::vector<LogicalFunction> rewrittenArgs;
                rewrittenArgs.reserve(configured->second.size());
                bool changed = false;
                for (const auto& arg : configured->second)
                {
                    auto rewrittenArg = resolveExpression(arg, modelCatalog, memo);
                    changed |= (rewrittenArg != arg);
                    rewrittenArgs.push_back(std::move(rewrittenArg));
                }
                if (changed)
                {
                    const auto definition = OperatorFunctionRegistry::instance().find(configured->first);
                    INVARIANT(definition.has_value(), "Operator function definition disappeared during model resolution");
                    return definition->createOperator(std::move(children.at(0)), rewrittenArgs).withTraitSet(op.getTraitSet());
                }
            }

            return op.withChildren(std::move(children));
        }};

    return visitor.apply(queryPlan);
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> InferModelResolutionRule::needs() const
{
    return {typeid(LogicalSourceExpansionRule), typeid(SinkBindingRule), typeid(AnonymousSinkBindingRule)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> InferModelResolutionRule::neededBy() const
{
    return {typeid(TypeInferenceRule), typeid(SemanticAnalysisBarrier)};
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PlanRuleRegistryReturnType InferModelResolutionRule::create(PlanRuleRegistryArguments arguments)
{
    return InferModelResolutionRule{arguments.modelCatalog};
}

}
