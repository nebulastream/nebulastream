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
#include <Sources/AsyncCallGraph.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <Async/HandoffChannel.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncOperatorReflection.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <Util/Reflection/SharedPtrReflection.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace detail
{
struct AsyncGraphScope
{
    Schema<QualifiedUnboundField, Ordered> inputSchema;
};

struct ReflectedAsyncCall
{
    Reflected asyncOperator;
    Reflected dependencies;
};

struct ReflectedAsyncCallGraph
{
    Schema<QualifiedUnboundField, Ordered> inputSchema;
    std::unordered_map<int64_t, std::string> definitions;
    Reflected calls;
    Reflected required;
    Reflected outputs;
};

struct ReflectedAsyncSourceConfig
{
    Reflected channel;
    AsyncCallGraph calls;
    size_t maxConcurrency;
};

bool validRuntimeType(DataType::Type type)
{
    switch (type)
    {
        case DataType::Type::BOOLEAN:
        case DataType::Type::CHAR:
        case DataType::Type::UINT8:
        case DataType::Type::UINT16:
        case DataType::Type::UINT32:
        case DataType::Type::UINT64:
        case DataType::Type::INT8:
        case DataType::Type::INT16:
        case DataType::Type::INT32:
        case DataType::Type::INT64:
        case DataType::Type::FLOAT32:
        case DataType::Type::FLOAT64:
        case DataType::Type::VARSIZED:
            return true;
        case DataType::Type::UNDEFINED:
            return false;
    }
    return false;
}

std::unordered_set<AsyncCall::Ptr>
collectReachableCalls(const std::vector<AsyncCall::Ptr>& requiredCalls, const std::vector<AsyncOutputMapping>& outputs)
{
    std::unordered_set<AsyncCall::Ptr> reachable;
    const auto markReachable = [&](this const auto& self, const AsyncCall::Ptr& call) -> void
    {
        if (!reachable.insert(call).second)
        {
            return;
        }
        for (const auto& dependency : call->getDependencies())
        {
            self(dependency);
        }
    };
    for (const auto& requiredCall : requiredCalls)
    {
        markReachable(requiredCall);
    }
    for (const auto& output : outputs)
    {
        if (const auto producer = output.value.getProducer())
        {
            markReachable(producer);
        }
    }
    return reachable;
}
}

InputFieldReference::InputFieldReference(std::shared_ptr<const detail::AsyncGraphScope> scope, QualifiedIdentifier field)
    : scope(std::move(scope)), field(std::move(field))
{
}

DataType InputFieldReference::getDataType() const
{
    const auto fieldValue = scope->inputSchema[field];
    INVARIANT(fieldValue.has_value(), "Async input field {} must belong to its graph", field);
    return fieldValue->getDataType();
}

AsyncCall::AsyncCall(std::shared_ptr<const detail::AsyncGraphScope> scope, AsyncOperator asyncOperator, std::vector<Ptr> dependencies)
    : scope(std::move(scope)), asyncOperator(std::move(asyncOperator)), dependencies(std::move(dependencies))
{
    for (const auto& field : this->asyncOperator.getWrittenFields())
    {
        resultTypes.push_back(field.getDataType());
    }
}

std::string AsyncCall::getFunctionType() const
{
    return asyncOperator.getType();
}

const AsyncOperator& AsyncCall::getAsyncOperator() const
{
    return asyncOperator;
}

const std::vector<DataType>& AsyncCall::getResultTypes() const
{
    return resultTypes;
}

const std::vector<AsyncCall::Ptr>& AsyncCall::getDependencies() const
{
    return dependencies;
}

AsyncResultReference AsyncCall::output(size_t index) const
{
    PRECONDITION(index < resultTypes.size(), "Async call has no output {}", index);
    return AsyncResultReference{shared_from_this(), index};
}

AsyncCallGraph::AsyncCallGraph(
    std::shared_ptr<const detail::AsyncGraphScope> scope,
    std::vector<AsyncCall::Ptr> calls,
    std::vector<AsyncOutputMapping> outputs,
    std::vector<AsyncCall::Ptr> requiredCalls)
    : scope(std::move(scope)), calls(std::move(calls)), outputs(std::move(outputs)), requiredCalls(std::move(requiredCalls))
{
}

const Schema<QualifiedUnboundField, Ordered>& AsyncCallGraph::getInputSchema() const
{
    return scope->inputSchema;
}

const std::vector<AsyncCall::Ptr>& AsyncCallGraph::getCalls() const
{
    return calls;
}

const std::vector<AsyncOutputMapping>& AsyncCallGraph::getOutputs() const
{
    return outputs;
}

const std::vector<AsyncCall::Ptr>& AsyncCallGraph::getRequiredCalls() const
{
    return requiredCalls;
}

AsyncInputValues AsyncCallGraph::createInputValues(
    std::function<RuntimeValue(const InputFieldReference&)> reader, std::unordered_map<AsyncCall::Ptr, SharedRuntimeValues> results) const
{
    return AsyncInputValues{scope, std::move(reader), std::move(results)};
}

AsyncCallGraphBuilder::AsyncCallGraphBuilder(Schema<QualifiedUnboundField, Ordered> inputSchema)
    : scope(std::make_shared<const detail::AsyncGraphScope>(detail::AsyncGraphScope{std::move(inputSchema)}))
{
    IF_PRECONDITION(std::unordered_set<QualifiedIdentifier> names;)
    for (const auto& field : scope->inputSchema)
    {
        visitRuntimeType(field.getDataType().type, []<typename>() { });
        PRECONDITION(names.insert(field.getFullyQualifiedName()).second, "Duplicate async input field {}", field.getFullyQualifiedName());
    }
}

void AsyncCallGraphBuilder::requireOpen() const
{
    PRECONDITION(!built, "Async graph builder already finalized");
}

InputFieldReference AsyncCallGraphBuilder::input(QualifiedIdentifier fieldName) const
{
    requireOpen();
    /// Match exact qualified names rather than Schema::operator[] suffix lookup.
    PRECONDITION(
        std::ranges::any_of(scope->inputSchema, [&](const auto& field) { return field.getFullyQualifiedName() == fieldName; }),
        "Unknown input field {}",
        fieldName);
    return InputFieldReference{scope, std::move(fieldName)};
}

AsyncCall::Ptr AsyncCallGraphBuilder::call(AsyncOperator asyncOperator, std::vector<AsyncCall::Ptr> dependencies)
{
    requireOpen();
    PRECONDITION(
        !asyncOperator.getType().empty() && asyncOperator.getWrittenFields().size() != 0,
        "An async call needs a function and at least one output type");
    IF_PRECONDITION(std::unordered_set<AsyncCall::Ptr> uniqueDependencies;)
    for (const auto& dependency : dependencies)
    {
        PRECONDITION(dependency && dependency->scope == scope, "Dependency belongs to another graph");
        PRECONDITION(uniqueDependencies.insert(dependency).second, "Duplicate async dependency");
    }
    for (const auto& field : asyncOperator.getWrittenFields())
    {
        visitRuntimeType(field.getDataType().type, []<typename>() { });
    }
    auto node = std::shared_ptr<AsyncCall>{new AsyncCall{scope, std::move(asyncOperator), std::move(dependencies)}};
    calls.push_back(node);
    return node;
}

void AsyncCallGraphBuilder::require(AsyncCall::Ptr node)
{
    requireOpen();
    PRECONDITION(node && node->scope == scope, "Required call belongs to another graph");
    if (std::ranges::find(requiredCalls, node) == requiredCalls.end())
    {
        requiredCalls.push_back(std::move(node));
    }
}

void AsyncCallGraphBuilder::exportOutput(AsyncInputAccessor value, QualifiedIdentifier outputField)
{
    requireOpen();
    if (const auto* inputRef = std::get_if<InputFieldReference>(&value.getSource()))
    {
        PRECONDITION(inputRef->scope == scope, "Cannot export foreign input field");
    }
    else if (const auto* resultRef = std::get_if<AsyncResultReference>(&value.getSource()))
    {
        PRECONDITION(resultRef->getProducer()->scope == scope, "Cannot export foreign result");
    }
    else
    {
        visitRuntimeType(value.getDataType().type, []<typename>() { });
    }
    PRECONDITION(
        std::ranges::none_of(outputs, [&](const auto& output) { return output.field == outputField; }),
        "Duplicate async output field {}",
        outputField);
    outputs.push_back({.value = std::move(value), .field = std::move(outputField)});
}

void AsyncCallGraphBuilder::exportOutput(InputFieldReference field, QualifiedIdentifier outputField)
{
    exportOutput(AsyncInputAccessor{std::move(field)}, std::move(outputField));
}

void AsyncCallGraphBuilder::exportOutput(AsyncResultReference result, QualifiedIdentifier outputField)
{
    exportOutput(AsyncInputAccessor{std::move(result)}, std::move(outputField));
}

AsyncCallGraph AsyncCallGraphBuilder::build()
{
    requireOpen();
    const auto reachable = detail::collectReachableCalls(requiredCalls, outputs);
    std::erase_if(calls, [&](const auto& call) { return !reachable.contains(call); });
    built = true;
    return AsyncCallGraph{scope, std::move(calls), std::move(outputs), std::move(requiredCalls)};
}

Reflected Reflector<AsyncCall>::operator()(const AsyncCall& call, const ReflectionContext& context) const
{
    PRECONDITION(call.scope == state.scope, "Async call belongs to another graph");
    const auto dependencyContext = context.with(AsyncReferenceSerializationContext{.scope = call.scope, .dependencies = nullptr});
    const auto operatorContext
        = context.with(AsyncReferenceSerializationContext{.scope = call.scope, .dependencies = &call.getDependencies()});
    return context.reflect(
        detail::ReflectedAsyncCall{
            .asyncOperator = operatorContext.reflect(call.getAsyncOperator()),
            .dependencies = dependencyContext.reflect(call.getDependencies()),
        });
}

Unreflector<std::shared_ptr<const AsyncCall>>::Unreflector(ContextType state) : state(std::move(state))
{
}

std::shared_ptr<const AsyncCall>
Unreflector<std::shared_ptr<const AsyncCall>>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    PRECONDITION(state != nullptr, "Shared pointer deserialization state must not be null");
    if (data.isEmpty())
    {
        return nullptr;
    }
    const auto graphState = context.tryGet<AsyncReferenceDeserializationContext>();
    PRECONDITION(graphState.has_value(), "Async call deserialization requires an active AsyncCallGraph context");
    PRECONDITION(graphState->builder != nullptr, "Async call deserialization requires an active AsyncCallGraph builder");
    PRECONDITION(graphState->inputNames != nullptr, "Async call deserialization requires an active AsyncCallGraph input schema");
    const auto id = context.unreflect<int64_t>(data);
    auto resolved = state->resolve<AsyncCall>(
        id,
        [&context, &graphState](const Reflected& definition)
        {
            const auto wireCall = context.unreflect<detail::ReflectedAsyncCall>(definition);
            const auto dependencyContext = context.with(
                AsyncReferenceDeserializationContext{
                    .scope = graphState->scope,
                    .builder = graphState->builder,
                    .inputNames = graphState->inputNames,
                    .declaredDependencies = nullptr,
                });
            auto dependencies = dependencyContext.unreflect<std::vector<AsyncCall::Ptr>>(wireCall.dependencies);
            std::unordered_set<AsyncCall::Ptr> uniqueDependencies;
            for (const auto& dependency : dependencies)
            {
                if (!dependency || dependency->scope != graphState->scope || !uniqueDependencies.insert(dependency).second)
                {
                    throw CannotDeserialize("Dangling or duplicate async dependency");
                }
            }
            const auto operatorContext = context.with(
                AsyncReferenceDeserializationContext{
                    .scope = graphState->scope,
                    .builder = graphState->builder,
                    .inputNames = graphState->inputNames,
                    .declaredDependencies = &dependencies,
                });
            auto op = operatorContext.unreflect<AsyncOperator>(wireCall.asyncOperator);
            const auto writtenFields = op.getWrittenFields();
            if (op.getType().empty() || writtenFields.size() == 0)
            {
                throw CannotDeserialize("Async call needs a function and at least one output");
            }
            for (const auto& field : writtenFields)
            {
                if (!detail::validRuntimeType(field.getDataType().type))
                {
                    throw CannotDeserialize("Invalid async output type");
                }
            }
            return std::const_pointer_cast<AsyncCall>(graphState->builder->call(std::move(op), std::move(dependencies)));
        });
    if (resolved->scope != graphState->scope)
    {
        throw CannotDeserialize("Async call id {} belongs to another graph", id);
    }
    return resolved;
}

Reflected Reflector<AsyncCallGraph>::operator()(const AsyncCallGraph& graph, const ReflectionContext& context) const
{
    const auto callPtrState = std::make_shared<SharedPointerSerializationState>();
    const auto scoped = context.with(callPtrState).with(AsyncReferenceSerializationContext{.scope = graph.scope, .dependencies = nullptr});
    auto reflectedCalls = scoped.reflect(graph.getCalls());
    auto reflectedRequired = scoped.reflect(graph.getRequiredCalls());
    auto reflectedOutputs = scoped.reflect(graph.getOutputs());
    return context.reflect(
        detail::ReflectedAsyncCallGraph{
            .inputSchema = graph.getInputSchema(),
            .definitions = callPtrState->getDefinitions(),
            .calls = std::move(reflectedCalls),
            .required = std::move(reflectedRequired),
            .outputs = std::move(reflectedOutputs),
        });
}

namespace
{
void exportRestoredOutputs(
    AsyncCallGraphBuilder& builder, const std::unordered_set<AsyncCall::Ptr>& declaredCalls, const std::vector<AsyncOutputMapping>& outputs)
{
    std::unordered_set<QualifiedIdentifier> outputNames;
    for (const auto& output : outputs)
    {
        if (const auto producer = output.value.getProducer(); producer && !declaredCalls.contains(producer))
        {
            throw CannotDeserialize("Dangling output producer");
        }
        if (!detail::validRuntimeType(output.value.getDataType().type))
        {
            throw CannotDeserialize("Invalid async output type");
        }
        if (!outputNames.insert(output.field).second)
        {
            throw CannotDeserialize("Duplicate async output field {}", output.field);
        }
        builder.exportOutput(output.value, output.field);
    }
}
}

AsyncCallGraph Unreflector<AsyncCallGraph>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    const auto wire = context.unreflect<detail::ReflectedAsyncCallGraph>(data);
    std::unordered_set<QualifiedIdentifier> inputNames;
    for (const auto& field : wire.inputSchema)
    {
        if (!inputNames.insert(field.getFullyQualifiedName()).second || !detail::validRuntimeType(field.getDataType().type))
        {
            throw CannotDeserialize("Invalid or duplicate async input field");
        }
    }

    const auto callPtrState = std::make_shared<SharedPointerDeserializationState>();
    callPtrState->addDefinitions(wire.definitions);
    AsyncCallGraphBuilder builder{wire.inputSchema};
    const auto scoped = context.with(callPtrState)
                            .with(
                                AsyncReferenceDeserializationContext{
                                    .scope = builder.scope,
                                    .builder = &builder,
                                    .inputNames = &inputNames,
                                    .declaredDependencies = nullptr,
                                });

    const auto calls = scoped.unreflect<std::vector<AsyncCall::Ptr>>(wire.calls);
    std::unordered_set<AsyncCall::Ptr> declaredCalls;
    for (const auto& call : calls)
    {
        if (!call || !declaredCalls.insert(call).second)
        {
            throw CannotDeserialize("Null or duplicate async call");
        }
    }
    for (const auto& call : calls)
    {
        for (const auto& dependency : call->getDependencies())
        {
            if (!declaredCalls.contains(dependency))
            {
                throw CannotDeserialize("Dangling async dependency");
            }
        }
    }

    std::unordered_set<AsyncCall::Ptr> requiredSet;
    for (const auto& requiredCall : scoped.unreflect<std::vector<AsyncCall::Ptr>>(wire.required))
    {
        if (!requiredCall || !declaredCalls.contains(requiredCall) || !requiredSet.insert(requiredCall).second)
        {
            throw CannotDeserialize("Dangling or duplicate required async root");
        }
        builder.require(requiredCall);
    }

    exportRestoredOutputs(builder, declaredCalls, scoped.unreflect<std::vector<AsyncOutputMapping>>(wire.outputs));
    return builder.build();
}

Reflected Reflector<AsyncSourceConfig>::operator()(const AsyncSourceConfig& config, const ReflectionContext& context) const
{
    INVARIANT(config.channel != nullptr, "AsyncSourceConfig requires a non-null channel");
    return context.reflect(
        detail::ReflectedAsyncSourceConfig{
            .channel = context.reflect(*config.channel),
            .calls = config.calls,
            .maxConcurrency = config.maxConcurrency.get(),
        });
}

AsyncSourceConfig Unreflector<AsyncSourceConfig>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    auto wire = context.unreflect<detail::ReflectedAsyncSourceConfig>(data);
    const auto maxConcurrency = NonZeroSize::tryCreate(wire.maxConcurrency);
    if (!maxConcurrency)
    {
        throw CannotDeserialize("AsyncSourceConfig maxConcurrency must be positive");
    }
    return AsyncSourceConfig{
        std::make_shared<HandoffChannel>(context.unreflect<HandoffChannel>(wire.channel)),
        std::move(wire.calls),
        *maxConcurrency,
    };
}
}
