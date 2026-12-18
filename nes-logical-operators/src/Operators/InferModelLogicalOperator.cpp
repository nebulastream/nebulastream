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

#include <Operators/InferModelLogicalOperator.hpp>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <iterator>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>
#include <folly/hash/Hash.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/ModelLogicalFunction.hpp>
#include <Functions/OperatorAsScalarFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>

namespace NES
{
namespace
{
std::vector<LogicalFunction> defaultModelInputArguments(const RegisteredModel& model)
{
    return model.getSchema().inputs
        | std::views::transform(
               [](const UnqualifiedUnboundField& field) -> LogicalFunction
               { return UnboundFieldAccessLogicalFunction{field.getFullyQualifiedName()}; })
        | std::ranges::to<std::vector>();
}

void validateModelInputArguments(const RegisteredModel& model, const std::vector<LogicalFunction>& arguments)
{
    const auto& modelInputs = model.getSchema().inputs;
    if (arguments.size() != modelInputs.size())
    {
        throw CannotInferSchema("Model '{}' expects {} input arguments, got {}", model.getName(), modelInputs.size(), arguments.size());
    }
    size_t index = 0;
    for (const auto& modelInput : modelInputs)
    {
        const auto& argument = arguments.at(index++);
        const auto argType = argument.getDataType();
        if (argType.nullable)
        {
            throw CannotInferSchema(
                "Input '{}' for model '{}' is nullable, but model inputs must not be nullable",
                modelInput.getFullyQualifiedName(),
                model.getName());
        }
        if (argType.type != modelInput.getDataType().type)
        {
            throw CannotInferSchema(
                "Type mismatch for model input '{}': argument '{}' has type {}, model expects {}",
                modelInput.getFullyQualifiedName(),
                argument.explain(ExplainVerbosity::Short),
                argType,
                modelInput.getDataType());
        }
    }
}

const RegisteredModel& unpackScalarModelCall(const std::vector<LogicalFunction>& args)
{
    if (args.empty())
    {
        throw InvalidQuerySyntax("INFER_MODEL requires a model argument");
    }
    const auto modelArg = args.front().tryGetAs<ModelLogicalFunction>();
    if (!modelArg)
    {
        throw InvalidQuerySyntax("INFER_MODEL model argument must be resolved before type inference");
    }
    const auto& model = modelArg.value()->getModel();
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
    return model;
}
}

InferModelLogicalOperator::InferModelLogicalOperator(WeakLogicalOperator self, RegisteredModel model)
    : ManagedByOperator(std::move(self)), model(std::move(model)), inputArguments(defaultModelInputArguments(this->model))
{
}

InferModelLogicalOperator::InferModelLogicalOperator(WeakLogicalOperator self, RegisteredModel model, LogicalOperator child)
    : ManagedByOperator(std::move(self))
    , model(std::move(model))
    , inputArguments(defaultModelInputArguments(this->model))
    , child(std::move(child))
{
    inferLocalSchema();
}

InferModelLogicalOperator::InferModelLogicalOperator(
    WeakLogicalOperator self, RegisteredModel model, LogicalOperator child, std::vector<LogicalFunction> inputArguments)
    : ManagedByOperator(std::move(self)), model(std::move(model)), inputArguments(std::move(inputArguments)), child(std::move(child))
{
    inferLocalSchema();
}

TypedLogicalOperator<InferModelLogicalOperator>
InferModelLogicalOperator::create(LogicalOperator child, RegisteredModel model, std::vector<LogicalFunction> inputArguments)
{
    return TypedLogicalOperator<InferModelLogicalOperator>{std::move(model), std::move(child), std::move(inputArguments)};
}

/// NOLINTBEGIN(readability-convert-member-functions-to-static) — satisfies OperatorAsScalarFunctionConcept
std::optional<Identifier> InferModelLogicalOperator::AsScalarFunction::inferResultName(const std::vector<LogicalFunction>& arguments) const
{
    if (arguments.empty())
    {
        return std::nullopt;
    }
    const auto modelArg = arguments.front().tryGetAs<ModelLogicalFunction>();
    if (!modelArg || modelArg.value()->getModel().getSchema().outputs.size() != 1U)
    {
        return std::nullopt;
    }
    return modelArg.value()->getModel().getSchema().outputs.begin()->getFullyQualifiedName();
}

DataType InferModelLogicalOperator::AsScalarFunction::inferResultType(const std::vector<LogicalFunction>& arguments) const
{
    const auto& model = unpackScalarModelCall(arguments);
    const std::vector<LogicalFunction> modelInputs(arguments.begin() + 1, arguments.end());
    validateModelInputArguments(model, modelInputs);
    return model.getSchema().outputs.begin()->getDataType();
}

LogicalOperator
InferModelLogicalOperator::AsScalarFunction::createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const
{
    const auto& model = unpackScalarModelCall(arguments);
    return LogicalOperator{create(std::move(child), model, std::vector<LogicalFunction>(arguments.begin() + 1, arguments.end()))};
}

std::optional<std::vector<LogicalFunction>>
InferModelLogicalOperator::AsScalarFunction::getArgumentsFromOperator(const LogicalOperator& op) const
{
    const auto inferModel = op.tryGetAs<InferModelLogicalOperator>();
    if (!inferModel || inferModel.value()->getModel().getSchema().outputs.size() != 1U)
    {
        return std::nullopt;
    }
    std::vector<LogicalFunction> arguments;
    arguments.reserve(1U + inferModel.value()->getInputArguments().size());
    arguments.emplace_back(ModelLogicalFunction{inferModel.value()->getModel()});
    std::ranges::copy(inferModel.value()->getInputArguments(), std::back_inserter(arguments));
    return arguments;
}

/// NOLINTEND(readability-convert-member-functions-to-static)

static_assert(OperatorAsScalarFunctionConcept<InferModelLogicalOperator::AsScalarFunction>);

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
std::string_view InferModelLogicalOperator::getName() const noexcept
{
    return NAME;
}

const RegisteredModel& InferModelLogicalOperator::getModel() const
{
    return model;
}

const std::vector<LogicalFunction>& InferModelLogicalOperator::getInputArguments() const
{
    return inputArguments;
}

bool InferModelLogicalOperator::operator==(const InferModelLogicalOperator& rhs) const
{
    return model == rhs.model && std::ranges::equal(inputArguments, rhs.inputArguments, StructuralFunctionEqual{})
        && outputSchema == rhs.outputSchema && getTraitSet() == rhs.getTraitSet();
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
std::string InferModelLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId opId) const
{
    const auto explainedInputs
        = inputArguments | std::views::transform([verbosity](const LogicalFunction& arg) { return arg.explain(verbosity); });
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format(
            "INFER_MODEL(opId: {}, inputFields: [{}], traitSet: {})", opId, fmt::join(explainedInputs, ", "), traitSet.explain(verbosity));
    }
    return fmt::format("INFER_MODEL(inputFields: [{}])", fmt::join(explainedInputs, ", "));
}

void InferModelLogicalOperator::inferLocalSchema()
{
    PRECONDITION(child.has_value(), "InferModel requires a child for local schema inference");
    const auto childOutput = child->getOutputSchema();

    TypeInferenceContext context{childOutput};
    std::vector<LogicalFunction> inferredInputs;
    inferredInputs.reserve(inputArguments.size());
    for (const auto& argument : inputArguments)
    {
        inferredInputs.push_back(context.inferType(argument));
    }
    validateModelInputArguments(model, inferredInputs);
    inputArguments = std::move(inferredInputs);

    const auto& modelOutputs = model.getSchema().outputs;
    auto outputFields = childOutput | RangeUnbinder{} | std::ranges::to<std::vector>();
    std::ranges::copy(modelOutputs, std::back_inserter(outputFields));
    auto outputSchemaOrCollisions = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(outputFields);
    if (!outputSchemaOrCollisions.has_value())
    {
        throw CannotInferSchema(
            "InferModel output schema has name collisions between child fields and model outputs: "
            + Schema<UnqualifiedUnboundField, Unordered>::createCollisionString(outputSchemaOrCollisions.error()));
    }
    outputSchema = std::move(outputSchemaOrCollisions).value();
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalOperatorConcept, cannot be static
InferModelLogicalOperator InferModelLogicalOperator::withInferredSchema() const
{
    PRECONDITION(child.has_value(), "InferModel requires a child");
    auto copy = *this;
    copy.child = copy.child->withInferredSchema();
    copy.inferLocalSchema();
    return copy;
}

TraitSet InferModelLogicalOperator::getTraitSet() const
{
    return traitSet;
}

InferModelLogicalOperator InferModelLogicalOperator::withTraitSet(TraitSet newTraitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(newTraitSet);
    return copy;
}

InferModelLogicalOperator InferModelLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> newChildren) const
{
    PRECONDITION(newChildren.size() == 1, "Can only set exactly one child for InferModel, got {}", newChildren.size());
    auto copy = *this;
    copy.child = std::move(newChildren.front());
    return copy;
}

InferModelLogicalOperator InferModelLogicalOperator::withChildren(std::vector<LogicalOperator> newChildren) const
{
    PRECONDITION(newChildren.size() == 1, "Can only set exactly one child for InferModel, got {}", newChildren.size());
    auto copy = *this;
    copy.child = std::move(newChildren.front());
    copy.inferLocalSchema();
    return copy;
}

Schema<Field, Unordered> InferModelLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "Accessed output schema before calling schema inference");
    return NES::bindToOperator(self.lock(), outputSchema.value());
}

Schema<Field, Ordered> InferModelLogicalOperator::getOrderedOutputSchema(const ChildOutputOrderProvider orderProvider) const
{
    PRECONDITION(child.has_value(), "InferModel requires a child to derive its ordered output schema");

    /// Concatenate child's ordered output and the model's ordered outputs; collisions are an error,
    std::vector<UnqualifiedUnboundField> fields = orderProvider(child.value()) | RangeUnbinder{} | std::ranges::to<std::vector>();
    std::ranges::copy(model.getSchema().outputs, std::back_inserter(fields));
    auto orderedOrCollisions = Schema<UnqualifiedUnboundField, Ordered>::tryCreateCollisionFree(std::move(fields));
    if (!orderedOrCollisions.has_value())
    {
        throw CannotInferSchema(
            "InferModel output schema has name collisions between child fields and model outputs: "
            + Schema<UnqualifiedUnboundField, Ordered>::createCollisionString(orderedOrCollisions.error()));
    }
    return NES::bindToOperator(self.lock(), std::move(orderedOrCollisions).value());
}

std::vector<LogicalOperator> InferModelLogicalOperator::getChildren() const
{
    if (child.has_value())
    {
        return {*child};
    }
    return {};
}

LogicalOperator InferModelLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Child not set when trying to retrieve child");
    return child.value();
}

Reflected Reflector<TypedLogicalOperator<InferModelLogicalOperator>>::operator()(
    const TypedLogicalOperator<InferModelLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(
        detail::ReflectedInferModelLogicalOperator{
            .child = op->getChild(), .model = context.reflect(op->getModel()), .inputArguments = op->getInputArguments()});
}

TypedLogicalOperator<InferModelLogicalOperator>
Unreflector<TypedLogicalOperator<InferModelLogicalOperator>>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto [child, model, inputArguments] = context.unreflect<detail::ReflectedInferModelLogicalOperator>(rfl);
    return InferModelLogicalOperator::create(std::move(child), context.unreflect<RegisteredModel>(model), std::move(inputArguments));
}

}

std::size_t std::hash<NES::InferModelLogicalOperator>::operator()(const NES::InferModelLogicalOperator& op) const noexcept
{
    size_t hash = std::hash<std::string>{}(op.getModel().getName());
    for (const auto& arg : op.getInputArguments())
    {
        hash = folly::hash::hash_combine(hash, NES::StructuralFunctionHash{}(arg));
    }
    return hash;
}
