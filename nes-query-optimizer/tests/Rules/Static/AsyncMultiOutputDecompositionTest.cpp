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
#include <Rules/Static/AsyncOperatorDecompositionRule.hpp>

#include <algorithm>
#include <cstddef>
#include <functional>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Operators/AsyncLoweringContext.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Reorderer.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/DynamicBase.hpp>
#include <Util/Reflection.hpp>
#include <boost/asio/awaitable.hpp>
#include <folly/hash/Hash.h>
#include <gtest/gtest.h>
#include <AsyncOperatorLoweringRegistry.hpp>
#include <AsyncOperatorUnreflectionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <OptimizerTestUtils.hpp>
#include <QueryOptimizerAsyncConfiguration.hpp>

namespace NES
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const DataType character{DataType::Type::CHAR, DataType::NULLABLE::NOT_NULLABLE};
const DataType nullableBytes{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE};

/// NOLINTEND(bugprone-throwing-static-initialization)

/// Distinct result types let the tests detect when a call reads the wrong output.
/// NOLINTNEXTLINE(misc-multiple-inheritance) AsynchronousOperator is a marker mixin alongside ManagedByOperator.
class TestMultiLogicalOperator final : public Reorderer, public ManagedByOperator, public AsynchronousOperator
{
public:
    TestMultiLogicalOperator(WeakLogicalOperator self, LogicalOperator child, LogicalFunction value)
        : ManagedByOperator(std::move(self)), child(std::move(child)), value(std::move(value))
    {
        infer();
    }

    static TypedLogicalOperator<TestMultiLogicalOperator> create(LogicalOperator child, LogicalFunction value);
    static AsyncOperator lowerToAsync(const TestMultiLogicalOperator& op, AsyncLoweringContext& context);

    [[nodiscard]] std::string_view getName() const noexcept { return "TestMulti"; }

    [[nodiscard]] const detail::DynamicBase* getDynamicBase() const
    {
        return static_cast<const detail::DynamicBase*>(static_cast<const Castable<AsynchronousOperator>*>(this));
    }

    [[nodiscard]] const LogicalFunction& getValue() const { return value; }

    [[nodiscard]] LogicalOperator getChild() const { return child; }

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
        fields.emplace_back(Identifier::parse("OUT0"), value.getDataType());
        fields.emplace_back(Identifier::parse("OUT1"), character);
        fields.emplace_back(Identifier::parse("OUT2"), nullableBytes);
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
        fields.emplace_back(Identifier::parse("OUT0"), value.getDataType());
        fields.emplace_back(Identifier::parse("OUT1"), character);
        fields.emplace_back(Identifier::parse("OUT2"), nullableBytes);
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

/// Config is all private and complete at construction; there is no default or late setter path.
class NativeTestMulti
{
public:
    NativeTestMulti(AsyncInputAccessor value, int marker, size_t privateLimit)
        : value(std::move(value)), marker(marker), privateLimit(privateLimit)
    {
    }

    [[nodiscard]] std::string_view getType() const { return "TEST_MULTI_NATIVE"; }

    [[nodiscard]] Schema<UnqualifiedUnboundField, Ordered> getWrittenFields() const
    {
        return {
            {Identifier::parse("OUT0"), value.getDataType()},
            {Identifier::parse("OUT1"), character},
            {Identifier::parse("OUT2"), nullableBytes}};
    }

    [[nodiscard]] std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
    prepare(AsyncExecutionContext&, const AsyncInputValues& inputs) const
    {
        return std::unique_ptr<PreparedAsyncCall>{std::make_unique<Prepared>(value(inputs))};
    }

    [[nodiscard]] const AsyncInputAccessor& getValue() const { return value; }

    [[nodiscard]] int getMarker() const { return marker; }

    [[nodiscard]] size_t getPrivateLimit() const { return privateLimit; }

private:
    class Prepared final : public PreparedAsyncCall
    {
    public:
        explicit Prepared(RuntimeValue value) : value(std::move(value)) { }

        Prepared(const Prepared&) = delete;
        Prepared& operator=(const Prepared&) = delete;
        Prepared(Prepared&&) = delete;
        Prepared& operator=(Prepared&&) = delete;
        ~Prepared() override = default;

        boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override
        {
            co_return SharedRuntimeValues::make(value, RuntimeValue{'A'}, RuntimeValue::null(nullableBytes));
        }

    private:
        RuntimeValue value;
    };

    AsyncInputAccessor value;
    int marker;
    size_t privateLimit;
};

struct ReflectedNativeTestMulti
{
    AsyncInputAccessor value;
    int marker;
    size_t privateLimit;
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
inline TypedLogicalOperator<TestMultiLogicalOperator> TestMultiLogicalOperator::create(LogicalOperator child, LogicalFunction value)
{
    return TypedLogicalOperator<TestMultiLogicalOperator>{std::move(child), std::move(value)};
}

template <>
struct Reflector<NativeTestMulti>
{
    Reflected operator()(const NativeTestMulti& op, const ReflectionContext& context) const
    {
        return context.reflect(
            ReflectedNativeTestMulti{.value = op.getValue(), .marker = op.getMarker(), .privateLimit = op.getPrivateLimit()});
    }
};

template <>
struct Unreflector<NativeTestMulti>
{
    NativeTestMulti operator()(const Reflected& reflected, const ReflectionContext& context) const
    {
        auto dto = context.unreflect<ReflectedNativeTestMulti>(reflected);
        return NativeTestMulti{std::move(dto.value), dto.marker, dto.privateLimit};
    }
};

template <>
struct Reflector<TypedLogicalOperator<TestMultiLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<TestMultiLogicalOperator>& op, const ReflectionContext& context) const
    {
        return context.reflect(ReflectedTestMultiLogical{.child = op->getChild(), .value = op->getValue()});
    }
};

template <>
struct Unreflector<TypedLogicalOperator<TestMultiLogicalOperator>>
{
    TypedLogicalOperator<TestMultiLogicalOperator> operator()(const Reflected& reflected, const ReflectionContext& context) const
    {
        auto dto = context.unreflect<ReflectedTestMultiLogical>(reflected);
        return TestMultiLogicalOperator::create(std::move(dto.child), std::move(dto.value));
    }
};

AsyncOperator TestMultiLogicalOperator::lowerToAsync(const TestMultiLogicalOperator& op, AsyncLoweringContext& context)
{
    return NativeTestMulti{context.lower(op.getValue()), 713, 17};
}

namespace
{
LogicalOperator withPlacement(const LogicalOperator& op)
{
    auto traits = op.getTraitSet();
    traits.insert(PlacementTrait{Host{"localhost"}});
    traits.insert(MemoryLayoutTypeTrait{MemoryLayoutType::ROW_LAYOUT});
    const Schema<UnqualifiedUnboundField, Ordered> order{
        op.getOutputSchema() | std::views::transform([](const Field& f) { return f.unbound(); })};
    traits.insert(FieldOrderingTrait{order});
    if (!traits.contains<FieldMappingTrait>())
    {
        std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier> mapping;
        for (const auto& field : order)
        {
            mapping.emplace(field, QualifiedIdentifier{field.getFullyQualifiedName()});
        }
        traits.insert(FieldMappingTrait{std::move(mapping)});
    }
    return op.withTraitSet(std::move(traits));
}

std::vector<TypedLogicalOperator<SourceDescriptorLogicalOperator>> asyncSources(const LogicalPlan& plan)
{
    auto result = getOperatorByType<SourceDescriptorLogicalOperator>(plan);
    std::erase_if(result, [](const auto& source) { return source->getSourceDescriptor().getSourceType() != Identifier::parse("Async"); });
    return result;
}

void registerNative()
{
    static_cast<void>(AsyncOperatorUnreflectionRegistry::instance().addEntry(
        "TEST_MULTI_NATIVE",
        [](const Reflected& value, const ReflectionContext& context) { return context.unreflect<NativeTestMulti>(value); }));
    static_cast<void>(
        AsyncOperatorLoweringRegistry::instance().addEntry("TestMulti", makeAsyncOperatorLowering<TestMultiLogicalOperator>()));
}
}

TEST(AsyncMultiOutputDecompositionTest, LowersNamedMultiResultTypesAndPreservesLimitsAndMetadata)
{
    registerNative();
    OptimizerTestUtils utils;
    const auto source = withPlacement(utils.createSource("multi_input", std::vector<std::string>{"seed"}));
    const auto seed = source.getOutputSchema().getFieldByName(Identifier::parse("seed")).value();
    const auto logical = withPlacement(TestMultiLogicalOperator::create(source, FieldAccessLogicalFunction{seed}));
    const auto plan
        = utils.createPlan(utils.createSink(logical, "multi_output", logical.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields()));
    const AsyncOperatorDecompositionRule rule{
        QueryOptimizerAsyncConfiguration{NonZeroSize{4}, NonZeroSize{9}}, OptimizerTestUtils::createCatalog()};
    const auto lowered = rule.apply(plan);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& config = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>();
    EXPECT_EQ(config.maxConcurrency, NonZeroSize{4});
    EXPECT_EQ(config.channel->getCapacity(), NonZeroSize{9});
    ASSERT_EQ(config.calls.getCalls().size(), 1);
    const auto native = config.calls.getCalls().front()->getAsyncOperator().getAs<NativeTestMulti>();
    EXPECT_EQ(native->getMarker(), 713);
    EXPECT_EQ(native->getPrivateLimit(), 17);
    EXPECT_EQ(config.calls.getCalls().front()->getResultTypes(), (std::vector<DataType>{seed.getDataType(), character, nullableBytes}));
    EXPECT_EQ(std::get<InputFieldReference>(native->getValue().getSource()).getDataType(), seed.getDataType());
    ASSERT_EQ(config.calls.getOutputs().size(), 4);
    ASSERT_EQ(lowered.getRootOperators().size(), 2);
    const auto handoffSink = lowered.getRootOperators().front().getAs<SinkLogicalOperator>();
    ASSERT_TRUE(handoffSink->getChild().tryGetAs<SourceDescriptorLogicalOperator>().has_value());
    EXPECT_EQ(
        handoffSink->getChild().getAs<SourceDescriptorLogicalOperator>()->getSourceDescriptor(),
        source.getAs<SourceDescriptorLogicalOperator>()->getSourceDescriptor());
    EXPECT_EQ(lowered.getRootOperators().back().getAs<SinkLogicalOperator>()->getChild(), sources.front());
    const auto sinkDescriptor = handoffSink->getSinkDescriptor();
    ASSERT_TRUE(sinkDescriptor.has_value());
    const auto sinkSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor->getSchema());
    ASSERT_NE(sinkSchema, nullptr);
    EXPECT_EQ(*sinkSchema, config.calls.getInputSchema());
    EXPECT_EQ(sinkSchema->size(), 1);
    EXPECT_EQ(sources.front()->getSourceDescriptor().getSchema().size(), 4);
}

TEST(AsyncMultiOutputDecompositionTest, FusedCallReadsTheRenamedThirdResult)
{
    registerNative();
    OptimizerTestUtils utils;
    const auto source = withPlacement(utils.createSource("input", std::vector<std::string>{"seed"}));
    const auto seed = source.getOutputSchema().getFieldByName(Identifier::parse("seed")).value();
    const auto first = withPlacement(TestMultiLogicalOperator::create(source, FieldAccessLogicalFunction{seed}));
    const auto third = first.getOutputSchema().getFieldByName(Identifier::parse("OUT2")).value();
    const auto alias = withPlacement(
        ProjectionLogicalOperator::create(
            first, {{Identifier::parse("payload"), FieldAccessLogicalFunction{third}}}, ProjectionLogicalOperator::Asterisk{false}));
    const auto payload = alias.getOutputSchema().getFieldByName(Identifier::parse("payload")).value();
    const auto second = withPlacement(TestMultiLogicalOperator::create(alias, FieldAccessLogicalFunction{payload}));
    const auto outputOrder = second.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto plan = utils.createPlan(utils.createSink(second, "output", outputOrder));
    const AsyncOperatorDecompositionRule rule{
        QueryOptimizerAsyncConfiguration{std::nullopt, std::nullopt}, OptimizerTestUtils::createCatalog()};

    const auto lowered = rule.apply(plan);
    const auto sources = asyncSources(lowered);
    ASSERT_EQ(sources.size(), 1);
    const auto& config = sources.front()->getSourceDescriptor().getPluginData().getAs<AsyncSourceConfig>();
    const auto& calls = config.calls.getCalls();
    ASSERT_EQ(calls.size(), 2);
    ASSERT_EQ(calls.back()->getDependencies().size(), 1);
    const auto consumer = calls.back()->getAsyncOperator().getAs<NativeTestMulti>();
    EXPECT_EQ(consumer->getValue().getDataType(), nullableBytes);
}

TEST(AsyncMultiOutputDecompositionTest, KeepsDiscardedMultiOutputInvocationAliveWhenOutputNamesAreReused)
{
    registerNative();
    OptimizerTestUtils utils;
    const auto ordinarySource = withPlacement(utils.createSource("distinct_input", std::vector<std::string>{"seed"}));
    auto first = withPlacement(
        TestMultiLogicalOperator::create(
            ordinarySource, FieldAccessLogicalFunction{ordinarySource.getOutputSchema()[Identifier::parse("seed")].value()}));
    const auto forwarded = withPlacement(
        ProjectionLogicalOperator::create(
            first,
            {{Identifier::parse("seed"), FieldAccessLogicalFunction{first.getOutputSchema()[Identifier::parse("seed")].value()}}},
            ProjectionLogicalOperator::Asterisk{false}));
    const auto second = withPlacement(
        TestMultiLogicalOperator::create(
            forwarded, FieldAccessLogicalFunction{forwarded.getOutputSchema()[Identifier::parse("seed")].value()}));
    const auto plan
        = utils.createPlan(utils.createSink(second, "distinct_output", second.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields()));
    const AsyncOperatorDecompositionRule rule{
        QueryOptimizerAsyncConfiguration{std::nullopt, std::nullopt}, OptimizerTestUtils::createCatalog()};
    const auto lowered = rule.apply(plan);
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
