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
#include <Functions/OperatorAsScalarLogicalFunction.hpp>

#include <cstddef>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <folly/hash/Hash.h>
#include <ErrorHandling.hpp>
#include <OperatorsAsScalarFunctionsRegistry.hpp>

namespace NES
{
OperatorAsScalarLogicalFunction::OperatorAsScalarLogicalFunction(std::string functionName, std::vector<LogicalFunction> arguments)
    : OperatorAsScalarLogicalFunction(std::move(functionName), std::move(arguments), DataType{})
{
}

OperatorAsScalarLogicalFunction::OperatorAsScalarLogicalFunction(
    std::string functionName, std::vector<LogicalFunction> arguments, DataType inferredType)
    : functionName(std::move(functionName)), arguments(std::move(arguments)), inferredType(std::move(inferredType))
{
}

const std::string& OperatorAsScalarLogicalFunction::getFunctionName() const
{
    return functionName;
}

std::optional<Identifier> OperatorAsScalarLogicalFunction::tryGetOutputName() const
{
    const auto definition = OperatorsAsScalarFunctionsRegistry::instance().find(functionName);
    PRECONDITION(definition.has_value(), "Unknown operator as scalar function '{}'", functionName);
    return definition->inferResultName(arguments);
}

Identifier OperatorAsScalarLogicalFunction::getOutputName() const
{
    auto outputName = tryGetOutputName();
    PRECONDITION(outputName.has_value(), "Result name for operator as scalar function '{}' is not yet resolved", functionName);
    return std::move(*outputName);
}

const std::vector<LogicalFunction>& OperatorAsScalarLogicalFunction::getArguments() const
{
    return arguments;
}

std::vector<LogicalFunction> OperatorAsScalarLogicalFunction::getChildren() const
{
    return arguments;
}

DataType OperatorAsScalarLogicalFunction::getDataType() const
{
    return inferredType;
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static) — satisfies LogicalFunctionConcept
std::string_view OperatorAsScalarLogicalFunction::getType() const
{
    return NAME;
}

std::string OperatorAsScalarLogicalFunction::explain(ExplainVerbosity verbosity) const
{
    std::string result = functionName + "(";
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (i != 0U)
        {
            result += ", ";
        }
        result += arguments.at(i).explain(verbosity);
    }
    return result + ")";
}

OperatorAsScalarLogicalFunction OperatorAsScalarLogicalFunction::withChildren(const std::vector<LogicalFunction>& children) const
{
    return {functionName, children, inferredType};
}

LogicalFunction OperatorAsScalarLogicalFunction::withInferredDataType(TypeInferenceContext& context) const
{
    std::vector<LogicalFunction> inferred;
    inferred.reserve(arguments.size());
    for (const auto& argument : arguments)
    {
        inferred.push_back(context.inferType(argument));
    }
    const auto entry = OperatorsAsScalarFunctionsRegistry::instance().find(functionName);
    PRECONDITION(entry.has_value(), "No operator as scalar function registered for {}", functionName);
    auto type = entry->inferResultType(inferred);
    return LogicalFunction{OperatorAsScalarLogicalFunction{functionName, std::move(inferred), std::move(type)}};
}

LogicalOperator OperatorAsScalarLogicalFunction::toLogicalOperator(LogicalOperator child) const
{
    const auto entry = OperatorsAsScalarFunctionsRegistry::instance().find(functionName);
    PRECONDITION(entry.has_value(), "No operator as scalar function registered for {}", functionName);
    const auto input = child.getOutputSchema();
    const auto originalChild = child;
    auto result = entry->createOperator(std::move(child), arguments);
    const auto operatorInputs = result.getChildren();
    if (operatorInputs.size() != 1U || operatorInputs.front() != originalChild)
    {
        throw InvalidQuerySyntax("Operator function '{}' must use the supplied unary input", functionName);
    }
    const auto output = result.getOutputSchema();
    if (output.size() != input.size() + 1U)
    {
        throw InvalidQuerySyntax("Operator function '{}' must append exactly one result field", functionName);
    }
    for (const auto& field : input)
    {
        const auto forwarded = output[field.getFullyQualifiedName()];
        if (!forwarded || forwarded->getDataType() != field.getDataType())
        {
            throw InvalidQuerySyntax("Operator function '{}' must preserve input fields", functionName);
        }
    }
    const auto declaredResultName = getOutputName();
    const auto resultField = output[declaredResultName];
    if (input[declaredResultName] || !resultField || resultField->getDataType() != inferredType)
    {
        throw InvalidQuerySyntax("Operator function '{}' must append its declared result field and type", functionName);
    }
    return result;
}

bool OperatorAsScalarLogicalFunction::operator==(const OperatorAsScalarLogicalFunction& rhs) const
{
    if (functionName != rhs.functionName || inferredType != rhs.inferredType || arguments.size() != rhs.arguments.size())
    {
        return false;
    }
    for (size_t i = 0; i < arguments.size(); ++i)
    {
        if (!StructuralFunctionEqual{}(arguments.at(i), rhs.arguments.at(i)))
        {
            return false;
        }
    }
    return true;
}

namespace
{
struct ReflectedOperatorAsScalarLogicalFunction
{
    std::string name;
    std::vector<LogicalFunction> arguments;
    DataType type;
};
}

Reflected Reflector<OperatorAsScalarLogicalFunction>::operator()(
    const OperatorAsScalarLogicalFunction& function, const ReflectionContext& context) const
{
    return context.reflect(
        ReflectedOperatorAsScalarLogicalFunction{
            .name = function.getFunctionName(), .arguments = function.getArguments(), .type = function.getDataType()});
}

OperatorAsScalarLogicalFunction
Unreflector<OperatorAsScalarLogicalFunction>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto state = context.unreflect<ReflectedOperatorAsScalarLogicalFunction>(reflected);
    if (!OperatorsAsScalarFunctionsRegistry::instance().find(state.name))
    {
        throw CannotDeserialize("Unknown operator as scalar function '{}'", state.name);
    }
    return {std::move(state.name), std::move(state.arguments), std::move(state.type)};
}
}

size_t std::hash<NES::OperatorAsScalarLogicalFunction>::operator()(const NES::OperatorAsScalarLogicalFunction& function) const noexcept
{
    size_t hash = std::hash<std::string>{}(function.getFunctionName());
    hash = folly::hash::hash_combine(hash, std::hash<NES::DataType>{}(function.getDataType()));
    for (const auto& arg : function.getArguments())
    {
        hash = folly::hash::hash_combine(hash, NES::StructuralFunctionHash{}(arg));
    }
    return hash;
}
