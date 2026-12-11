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
#include <cstddef>
#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>

namespace NES
{
namespace detail
{
struct AsyncGraphScope;
}

/// One operator invocation node in an AsyncCallGraph, owning its erased AsyncOperator configuration
/// and ordered list of upstream AsyncCall dependencies within the same graph scope.
class AsyncCall final : public std::enable_shared_from_this<AsyncCall>
{
public:
    using Ptr = std::shared_ptr<const AsyncCall>;
    AsyncCall(const AsyncCall&) = delete;
    AsyncCall& operator=(const AsyncCall&) = delete;
    AsyncCall(AsyncCall&&) = delete;
    AsyncCall& operator=(AsyncCall&&) = delete;
    ~AsyncCall() = default;
    [[nodiscard]] std::string getFunctionType() const;
    [[nodiscard]] const AsyncOperator& getAsyncOperator() const;
    [[nodiscard]] const std::vector<DataType>& getResultTypes() const;
    [[nodiscard]] const std::vector<Ptr>& getDependencies() const;
    [[nodiscard]] AsyncResultReference output(size_t index) const;

private:
    friend class AsyncCallGraphBuilder;
    friend class AsyncInputAccessor;
    friend struct Reflector<AsyncCall>;
    friend struct Unreflector<std::shared_ptr<const AsyncCall>>;
    friend struct Reflector<AsyncResultReference>;
    friend struct Unreflector<AsyncResultReference>;
    AsyncCall(std::shared_ptr<const detail::AsyncGraphScope> scope, AsyncOperator asyncOperator, std::vector<Ptr> dependencies);
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    AsyncOperator asyncOperator;
    std::vector<Ptr> dependencies;
    std::vector<DataType> resultTypes;
};

/// Binds an evaluated value (input field, async call output, or constant) to an output column written by AsyncSource.
struct AsyncOutputMapping
{
    AsyncInputAccessor value;
    QualifiedIdentifier field;
};

/// Immutable per-region DAG of async operator calls executed once per input row by AsyncSource.
class AsyncCallGraph
{
public:
    [[nodiscard]] const Schema<QualifiedUnboundField, Ordered>& getInputSchema() const;
    [[nodiscard]] const std::vector<AsyncCall::Ptr>& getCalls() const;
    [[nodiscard]] const std::vector<AsyncOutputMapping>& getOutputs() const;
    [[nodiscard]] const std::vector<AsyncCall::Ptr>& getRequiredCalls() const;
    [[nodiscard]] AsyncInputValues createInputValues(
        std::function<RuntimeValue(const InputFieldReference&)> reader,
        std::unordered_map<AsyncCall::Ptr, SharedRuntimeValues> results) const;

private:
    friend class AsyncCallGraphBuilder;
    friend struct Reflector<AsyncCallGraph>;
    AsyncCallGraph(
        std::shared_ptr<const detail::AsyncGraphScope> scope,
        std::vector<AsyncCall::Ptr> calls,
        std::vector<AsyncOutputMapping> outputs,
        std::vector<AsyncCall::Ptr> requiredCalls);
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    std::vector<AsyncCall::Ptr> calls;
    std::vector<AsyncOutputMapping> outputs;
    std::vector<AsyncCall::Ptr> requiredCalls;
};

/// Single-use builder for an AsyncCallGraph.
///
/// Every handle created through `input()` or `call()` is tagged with this builder's private graph scope so
/// references from different graphs cannot be mixed. `build()` finalizes the graph and prunes any calls not
/// reachable from either an exported output column (`exportOutput`) or a side-effect root (`require`).
class AsyncCallGraphBuilder
{
public:
    explicit AsyncCallGraphBuilder(Schema<QualifiedUnboundField, Ordered> inputSchema = {});
    AsyncCallGraphBuilder(const AsyncCallGraphBuilder&) = delete;
    AsyncCallGraphBuilder& operator=(const AsyncCallGraphBuilder&) = delete;
    AsyncCallGraphBuilder(AsyncCallGraphBuilder&&) = delete;
    AsyncCallGraphBuilder& operator=(AsyncCallGraphBuilder&&) = delete;
    ~AsyncCallGraphBuilder() = default;

    /// Reference an exact field from `inputSchema` so calls in this graph can read it from the incoming row.
    [[nodiscard]] InputFieldReference input(QualifiedIdentifier fieldName) const;

    /// Add an async operator invocation that awaits `dependencies` before running.
    [[nodiscard]] AsyncCall::Ptr call(AsyncOperator asyncOperator, std::vector<AsyncCall::Ptr> dependencies = {});

    /// Mark `node` as a side-effect root that must execute per row even if none of its outputs are exported.
    void require(AsyncCall::Ptr node);

    /// Materialize `value` into `outputField` of the outgoing row (retaining any producer as a graph root).
    void exportOutput(AsyncInputAccessor value, QualifiedIdentifier outputField);
    void exportOutput(InputFieldReference field, QualifiedIdentifier outputField);
    void exportOutput(AsyncResultReference result, QualifiedIdentifier outputField);

    /// Finalize the graph, pruning any calls unreachable from `exportOutput` or `require`.
    [[nodiscard]] AsyncCallGraph build();

private:
    friend struct Unreflector<AsyncCallGraph>;
    void requireOpen() const;
    std::shared_ptr<const detail::AsyncGraphScope> scope;
    std::vector<AsyncCall::Ptr> calls;
    std::vector<AsyncOutputMapping> outputs;
    std::vector<AsyncCall::Ptr> requiredCalls;
    bool built = false;
};

template <>
struct Reflector<AsyncCall>
{
    using ContextType = AsyncReferenceSerializationContext;

    explicit Reflector(ContextType state) : state(std::move(state)) { }

    Reflected operator()(const AsyncCall&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Unreflector<std::shared_ptr<const AsyncCall>>
{
    using ContextType = std::shared_ptr<SharedPointerDeserializationState>;

    explicit Unreflector(ContextType state);

    std::shared_ptr<const AsyncCall> operator()(const Reflected&, const ReflectionContext&) const;

private:
    ContextType state;
};

template <>
struct Reflector<AsyncCallGraph>
{
    Reflected operator()(const AsyncCallGraph&, const ReflectionContext&) const;
};

template <>
struct Unreflector<AsyncCallGraph>
{
    AsyncCallGraph operator()(const Reflected&, const ReflectionContext&) const;
};
}
