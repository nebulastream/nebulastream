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

#include <Rules/Static/AsyncDecompositionTest.hpp>

#include <cstddef>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <folly/hash/Hash.h>
#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/AsyncLoweringContext.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Reorderer.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/DynamicBase.hpp>
#include <Util/NonZeroSize.hpp>
#include <Util/Reflection.hpp>
#include <AsyncOperatorLoweringRegistry.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerAsyncConfiguration.hpp>

namespace NES
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const DataType character{DataType::Type::CHAR, DataType::NULLABLE::NOT_NULLABLE};
const DataType nullableBytes{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE};

/// NOLINTEND(bugprone-throwing-static-initialization)

namespace
{
/// Distinct result types let the tests detect when a call reads the wrong output.
Schema<UnqualifiedUnboundField, Ordered> multiResults(const DataType& inputType)
{
    return {{Identifier::parse("OUT0"), inputType}, {Identifier::parse("OUT1"), character}, {Identifier::parse("OUT2"), nullableBytes}};
}
}

/// NOLINTNEXTLINE(misc-multiple-inheritance) AsynchronousOperator is a marker mixin alongside ManagedByOperator.
class TestMultiLogicalOperator final : public Reorderer, public ManagedByOperator, public AsynchronousOperator
{
public:
    TestMultiLogicalOperator(WeakLogicalOperator self, LogicalOperator child, LogicalFunction value)
        : ManagedByOperator(std::move(self)), child(std::move(child)), value(std::move(value))
    {
        infer();
    }

    static AsyncOperator lowerToAsync(const TestMultiLogicalOperator& op, AsyncLoweringContext& context);

    [[nodiscard]] std::string_view getName() const noexcept { return "TestMulti"; }

    [[nodiscard]] const detail::DynamicBase* getDynamicBase() const
    {
        return static_cast<const detail::DynamicBase*>(static_cast<const Castable<AsynchronousOperator>*>(this));
    }

    [[nodiscard]] const LogicalFunction& getValue() const { return value; }

    [[nodiscard]] const LogicalOperator& getChild() const { return child; }

    [[nodiscard]] std::vector<LogicalOperator> getChildren() const { return {child}; }

    [[nodiscard]] TraitSet getTraitSet() const { return traits; }

    [[nodiscard]] Schema<Field, Unordered> getOutputSchema() const
    {
        PRECONDITION(schema.has_value(), "TestMulti schema unavailable");
        return bindToOperator(self.lock(), *schema);
    }

    [[nodiscard]] Schema<Field, Ordered> getOrderedOutputSchema(ChildOutputOrderProvider order) const override
    {
        auto fields = order(child) | RangeUnbinder{} | std::ranges::to<std::vector>();
        fields.append_range(multiResults(value.getDataType()));
        return bindToOperator(self.lock(), Schema<UnqualifiedUnboundField, Ordered>{std::move(fields)});
    }

    [[nodiscard]] TestMultiLogicalOperator withChildrenUnsafe(std::vector<LogicalOperator> children) const
    {
        PRECONDITION(children.size() == 1, "TestMulti requires one child");
        auto copy = *this;
        copy.child = std::move(children.front());
        return copy;
    }

    [[nodiscard]] TestMultiLogicalOperator withChildren(std::vector<LogicalOperator> children) const
    {
        auto copy = withChildrenUnsafe(std::move(children));
        copy.infer();
        return copy;
    }

    [[nodiscard]] TestMultiLogicalOperator withInferredSchema() const { return withChildren({child.withInferredSchema()}); }

    [[nodiscard]] TestMultiLogicalOperator withTraitSet(TraitSet valueTraits) const
    {
        auto copy = *this;
        copy.traits = std::move(valueTraits);
        return copy;
    }

    [[nodiscard]] std::string explain(ExplainVerbosity verbosity, OperatorId) const
    {
        return "TEST_MULTI(value: " + value.explain(verbosity) + ")";
    }

    [[nodiscard]] bool operator==(const TestMultiLogicalOperator& other) const
    {
        return StructuralFunctionEqual{}(value, other.value) && schema == other.schema && traits == other.traits;
    }

private:
    void infer()
    {
        TypeInferenceContext context{child.getOutputSchema()};
        value = context.inferType(value);
        auto fields = child.getOutputSchema() | RangeUnbinder{} | std::ranges::to<std::vector>();
        fields.append_range(multiResults(value.getDataType()));
        auto result = Schema<UnqualifiedUnboundField, Unordered>::tryCreateCollisionFree(std::move(fields));
        if (!result)
        {
            throw CannotInferSchema("TestMulti output collision");
        }
        schema = std::move(*result);
    }

    LogicalOperator child;
    LogicalFunction value;
    TraitSet traits;
    std::optional<Schema<UnqualifiedUnboundField, Unordered>> schema;
};

/// The optimizer must preserve settings that only the operator can supply.
class NativeTestMulti
{
public:
    struct Config
    {
        AsyncInputAccessor value;
        int marker;
        size_t privateLimit;
    };

    explicit NativeTestMulti(Config config) : config(std::move(config)) { }

    [[nodiscard]] const Config& getConfig() const { return config; }

    [[nodiscard]] std::string_view getType() const { return "TEST_MULTI_NATIVE"; }

    [[nodiscard]] Schema<UnqualifiedUnboundField, Ordered> getWrittenFields() const { return multiResults(config.value.getDataType()); }

    [[nodiscard]] static std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
    prepare(AsyncExecutionContext&, const AsyncInputValues&)
    {
        return std::unexpected{UnsupportedQuery("This test operator only supports planning")};
    }

private:
    Config config;
};

struct ReflectedTestMultiLogical
{
    LogicalOperator child;
    LogicalFunction value;
};

}

namespace std
{
template <>
struct hash<NES::TestMultiLogicalOperator>
{
    size_t operator()(const NES::TestMultiLogicalOperator& op) const noexcept
    {
        return folly::hash::hash_combine(0, NES::StructuralFunctionHash{}(op.getValue()));
    }
};
}

namespace NES
{
template <>
struct Reflector<NativeTestMulti>
{
    Reflected operator()(const NativeTestMulti& op, const ReflectionContext& context) const { return context.reflect(op.getConfig()); }
};

template <>
struct Reflector<TypedLogicalOperator<TestMultiLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<TestMultiLogicalOperator>& op, const ReflectionContext& context) const
    {
        return context.reflect(ReflectedTestMultiLogical{.child = op->getChild(), .value = op->getValue()});
    }
};

constexpr int TEST_MARKER = 713;
constexpr size_t TEST_PRIVATE_LIMIT = 17;

AsyncOperator TestMultiLogicalOperator::lowerToAsync(const TestMultiLogicalOperator& op, AsyncLoweringContext& context)
{
    return NativeTestMulti{{.value = context.lower(op.getValue()), .marker = TEST_MARKER, .privateLimit = TEST_PRIVATE_LIMIT}};
}

namespace
{
class AsyncMultiOutputDecompositionTest : public AsyncDecompositionTest
{
protected:
    static void SetUpTestSuite()
    {
        static_cast<void>(
            AsyncOperatorLoweringRegistry::instance().addEntry("TestMulti", makeAsyncOperatorLowering<TestMultiLogicalOperator>()));
    }

    static LogicalOperator multi(const LogicalOperator& child, const std::string& name)
    {
        return placed(TypedLogicalOperator<TestMultiLogicalOperator>{child, FieldAccessLogicalFunction{field(child, name)}});
    }

    const LogicalOperator source = input({"seed"});
    const LogicalOperator first = multi(source, "seed");

    LogicalPlan multiOutputPlan(const LogicalOperator& op)
    {
        return utils.createPlan(utils.createSink(op, "output", op.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields()));
    }
};

TEST_F(AsyncMultiOutputDecompositionTest, LowersNamedMultiResultTypesAndPreservesLimitsAndMetadata)
{
    const auto seed = field(source, "seed");
    const auto lowered = decompose(multiOutputPlan(first), {NonZeroSize{4}, NonZeroSize{9}});
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& config = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>();
    EXPECT_EQ(config.maxConcurrency, NonZeroSize{4});
    EXPECT_EQ(config.channel->getCapacity(), NonZeroSize{9});
    ASSERT_EQ(config.calls.getCalls().size(), 1);
    const auto native = config.calls.getCalls().front()->getAsyncOperator().getAs<NativeTestMulti>();
    EXPECT_EQ(native->getConfig().marker, TEST_MARKER);
    EXPECT_EQ(native->getConfig().privateLimit, TEST_PRIVATE_LIMIT);
    EXPECT_EQ(config.calls.getCalls().front()->getResultTypes(), (std::vector<DataType>{seed.getDataType(), character, nullableBytes}));
    EXPECT_EQ(std::get<InputFieldReference>(native->getConfig().value.getSource()).getDataType(), seed.getDataType());
    ASSERT_EQ(config.calls.getOutputs().size(), 4);
    EXPECT_EQ(config.calls.getInputSchema().size(), 1);
    expectHandoff(lowered, source, sources.front());
    EXPECT_EQ(sources.front()->getSourceDescriptor().getSchema().size(), 4);
}

TEST_F(AsyncMultiOutputDecompositionTest, FusedCallReadsTheRenamedThirdResult)
{
    const auto alias = projectField(first, "OUT2", "payload");
    const auto second = multi(alias, "payload");

    const auto lowered = decompose(multiOutputPlan(second));
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& config = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>();
    const auto& calls = config.calls.getCalls();
    ASSERT_EQ(calls.size(), 2);
    ASSERT_EQ(calls.back()->getDependencies().size(), 1);
    const auto consumer = calls.back()->getAsyncOperator().getAs<NativeTestMulti>();
    EXPECT_EQ(consumer->getConfig().value.getDataType(), nullableBytes);
}

TEST_F(AsyncMultiOutputDecompositionTest, KeepsDiscardedMultiOutputInvocationAliveWhenOutputNamesAreReused)
{
    const auto forwarded = projectField(first, "seed", "seed");
    const auto second = multi(forwarded, "seed");

    const auto lowered = decompose(multiOutputPlan(second));
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& graph = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>().calls;
    ASSERT_EQ(graph.getCalls().size(), 2);
    EXPECT_EQ(graph.getRequiredCalls().size(), 2);
    EXPECT_NE(graph.getCalls()[0], graph.getCalls()[1]);
    EXPECT_TRUE(graph.getCalls()[0]->getDependencies().empty());
    EXPECT_TRUE(graph.getCalls()[1]->getDependencies().empty());
}
}
}
