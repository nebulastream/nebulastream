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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <ranges>
#include <sstream>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <gtest/gtest.h>
#include <rfl/Generic.hpp>
#include <rfl/json/read.hpp>
#include <rfl/json/write.hpp>

#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Debug/DebugHelpers.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/BooleanFunctions/AndLogicalFunction.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/BooleanFunctions/OrLogicalFunction.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/GreaterEqualsLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/LessEqualsLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/Sources/SourceNameLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/Trait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>


using namespace NES;

class LogicalPlanTest : public ::testing::Test
{
public:
    explicit LogicalPlanTest()
        : testFieldIdentifier(Identifier::parse("testField"))
        , sourceOp{Identifier::parse("Source")}
        , sourceOp2{[this]
                    {
                        const auto dummySchema = Schema<UnqualifiedUnboundField, Ordered>{
                            UnqualifiedUnboundField{testFieldIdentifier, DataTypeProvider::provideDataType(DataType::Type::UINT64)}};
                        auto logicalSource = LogicalSource{Identifier::parse("Source"), dummySchema};
                        const Schema<LiteralConfigValue, Ordered> values{
                            LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
                            LiteralConfigValue{QualifiedIdentifier::parse("boundedness"), "BOUNDED"},
                            LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
                            LiteralConfigValue{QualifiedIdentifier::parse("type"), "CSV"},
                            LiteralConfigValue{QualifiedIdentifier::parse("tuple_delimiter"), "\n"},
                            LiteralConfigValue{QualifiedIdentifier::parse("field_delimiter"), ","}};
                        auto configSchema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV")).value();
                        auto [generalConfig, pluginConfig, inputFormatterDescriptor, declaredSchema]
                            = configSchema.resolveConfigs(values).value();
                        return PhysicalSourceBuilder{std::move(generalConfig), std::move(pluginConfig), std::move(inputFormatterDescriptor)}
                            .build(PhysicalSourceId{1}, *logicalSource.getSchema(), logicalSource.getLogicalSourceName())
                            .value();
                    }()}
        , selectionOp{UnboundFieldAccessLogicalFunction{testFieldIdentifier}}

    {
    }

protected:
    void SetUp() override { }

    Identifier testFieldIdentifier;
    TypedLogicalOperator<SourceNameLogicalOperator> sourceOp;
    TypedLogicalOperator<SourceDescriptorLogicalOperator> sourceOp2;
    TypedLogicalOperator<SelectionLogicalOperator> selectionOp;
};

TEST_F(LogicalPlanTest, SourceDescriptorBoundednessSurvivesReflection)
{
    const ReflectionContext context;
    const auto reflected = context.reflect(sourceOp2->getSourceDescriptor());
    EXPECT_EQ(context.unreflect<SourceDescriptor>(reflected).getBoundedness(), SourceBoundedness::Bounded);
}

TEST_F(LogicalPlanTest, SingleRootConstructor)
{
    const LogicalPlan plan(INVALID_QUERY_ID, {sourceOp});
    EXPECT_EQ(plan.getRootOperators().size(), 1);
    EXPECT_EQ(plan.getRootOperators()[0], sourceOp);
}

TEST_F(LogicalPlanTest, MultipleRootsConstructor)
{
    const std::vector<LogicalOperator> roots = {sourceOp, selectionOp};
    const auto queryId = QueryId{1};
    LogicalPlan plan(queryId, roots);
    EXPECT_EQ(plan.getRootOperators().size(), 2);
    EXPECT_EQ(plan.getQueryId(), queryId);
    EXPECT_EQ(plan.getRootOperators()[0], sourceOp);
    EXPECT_EQ(plan.getRootOperators()[1], selectionOp);
}

TEST_F(LogicalPlanTest, CopyConstructor)
{
    const LogicalPlan original(INVALID_QUERY_ID, {sourceOp});
    const LogicalPlan& copy(original);
    EXPECT_EQ(copy.getRootOperators().size(), 1);
    EXPECT_EQ(copy.getRootOperators()[0], sourceOp);
}

TEST_F(LogicalPlanTest, GetParents)
{
    const auto sourceOp = SourceNameLogicalOperator::create(Identifier::parse("source"));
    const auto selectionOp
        = SelectionLogicalOperator::create(UnboundFieldAccessLogicalFunction(Identifier::parse("field"))).withChildrenUnsafe({sourceOp});
    const auto plan = LogicalPlan(INVALID_QUERY_ID, {selectionOp});
    const auto parents = getParents(plan, sourceOp);
    EXPECT_EQ(parents.size(), 1);
    EXPECT_EQ(parents[0], selectionOp);
}

TEST_F(LogicalPlanTest, GetOperatorByType)
{
    const auto sourceOp = SourceNameLogicalOperator::create(Identifier::parse("source"));
    const auto plan = LogicalPlan(INVALID_QUERY_ID, {sourceOp});
    const auto sourceOperators = getOperatorByType<SourceNameLogicalOperator>(plan);
    EXPECT_EQ(sourceOperators.size(), 1);
    EXPECT_EQ(LogicalOperator{sourceOperators[0]}, sourceOp);
}

TEST_F(LogicalPlanTest, GetOperatorsById)
{
    const auto sourceOp = SourceNameLogicalOperator::create(Identifier::parse("TestSource"));
    const auto selectionOp = SelectionLogicalOperator::create(UnboundFieldAccessLogicalFunction{Identifier::parse("fn")})
                                 .withChildrenUnsafe(std::vector<LogicalOperator>{sourceOp});
    const LogicalOperator sinkOp{SinkLogicalOperator::create(Identifier::parse("TestSink")).withChildrenUnsafe({selectionOp})};
    const LogicalPlan plan(INVALID_QUERY_ID, {sinkOp});
    const auto op1 = getOperatorById(plan, sourceOp.getId());
    EXPECT_TRUE(op1.has_value());
    ///NOLINTNEXTLINE(bugprone-unchecked-optional-access)
    EXPECT_EQ(op1.value().getId(), sourceOp.getId());
    const auto op2 = getOperatorById(plan, selectionOp.getId());
    EXPECT_TRUE(op2.has_value());
    EXPECT_EQ(op2.value().getId(), selectionOp.getId());
    const auto op3 = getOperatorById(plan, sinkOp.getId());
    EXPECT_TRUE(op3.has_value());
    EXPECT_EQ(op3.value().getId(), sinkOp.getId());
}

namespace
{
struct TestTrait final : DefaultTrait<TestTrait>
{
    static constexpr std::string_view NAME = "TestTrait";

    [[nodiscard]] std::string_view getName() const override { return NAME; }
};
}

template <>
struct Reflector<TestTrait>
{
    Reflected operator()(const TestTrait&, const ReflectionContext&) const { return Reflected{}; };
};

template <>
struct Unreflector<TestTrait>
{
    TestTrait operator()(const Reflected&, const ReflectionContext&) const { return TestTrait{}; };
};

TEST_F(LogicalPlanTest, AddTraits)
{
    EXPECT_TRUE(std::ranges::empty(sourceOp.getTraitSet()));
    const auto sourceWithTrait = sourceOp->withTraitSet(TraitSet{TestTrait{}});
    auto sourceTraitSet = sourceWithTrait.getTraitSet();
    EXPECT_EQ(std::ranges::size(sourceTraitSet), 1);
    EXPECT_TRUE(sourceTraitSet.tryGet<TestTrait>().has_value());
}

TEST_F(LogicalPlanTest, GetLeafOperators)
{
    /// source1 -> selection -> source2
    std::vector<LogicalOperator> children = {sourceOp2};
    selectionOp = selectionOp->withChildrenUnsafe(children);
    children = {selectionOp};
    sourceOp = sourceOp->withChildrenUnsafe(children);
    const LogicalPlan plan(INVALID_QUERY_ID, {sourceOp});
    auto leafOperators = getLeafOperators(plan);
    EXPECT_EQ(leafOperators.size(), 1);
    EXPECT_EQ(leafOperators[0], sourceOp2);
}

TEST_F(LogicalPlanTest, GetAllOperators)
{
    /// source1 -> selection -> source2
    std::vector<LogicalOperator> children = {sourceOp2};
    selectionOp = selectionOp->withChildrenUnsafe(children);
    children = {selectionOp};
    sourceOp = sourceOp->withChildrenUnsafe(children);
    const LogicalPlan plan(INVALID_QUERY_ID, {sourceOp});
    const auto allOperators = flatten(plan);
    EXPECT_EQ(allOperators.size(), 3);
    EXPECT_TRUE(allOperators.contains(sourceOp));
    EXPECT_TRUE(allOperators.contains(selectionOp));
    EXPECT_TRUE(allOperators.contains(sourceOp2));
}

TEST_F(LogicalPlanTest, EqualityOperator)
{
    const LogicalPlan plan1(INVALID_QUERY_ID, {sourceOp});
    const LogicalPlan plan2(INVALID_QUERY_ID, {sourceOp});
    EXPECT_TRUE(plan1 == plan2);

    const LogicalPlan plan3(INVALID_QUERY_ID, {selectionOp});
    EXPECT_FALSE(plan1 == plan3);
}

TEST_F(LogicalPlanTest, OutputOperator)
{
    const LogicalPlan plan(INVALID_QUERY_ID, {sourceOp});
    std::stringstream ss;
    ss << plan;
    EXPECT_FALSE(ss.str().empty());
}

TEST_F(LogicalPlanTest, DebugViewBuildsLabeledTree)
{
    const auto source = SourceNameLogicalOperator::create(Identifier::parse("sensors"));
    const auto filter = SelectionLogicalOperator::create(UnboundFieldAccessLogicalFunction{Identifier::parse("temperature")})
                            .withChildrenUnsafe({source});
    const auto sink = SinkLogicalOperator::create(Identifier::parse("ResultSink")).withChildrenUnsafe({filter});
    const LogicalPlan plan(INVALID_QUERY_ID, {sink});

    const auto planView = Debug::view(plan);
    EXPECT_NE(planView.plan.find("LogicalPlan"), std::string::npos);
    ASSERT_EQ(planView.roots.size(), 1);
    EXPECT_EQ(planView.roots[0].op, "SINK(RESULTSINK)");
    ASSERT_EQ(planView.roots[0].children.size(), 1);
    EXPECT_EQ(planView.roots[0].children[0].op, "SELECTION(TEMPERATURE)");
    ASSERT_EQ(planView.roots[0].children[0].children.size(), 1);
    EXPECT_EQ(planView.roots[0].children[0].children[0].op, "SOURCE(SENSORS)");
}

/// NOLINTBEGIN(bugprone-unchecked-optional-access)
TEST_F(LogicalPlanTest, LogicalFunctionIdentityDecodeRejectsUnknownFunctionType)
{
    const LogicalFunction function = ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::UINT64), "1"};

    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto encoded = ReflectionContext{writerState}.reflect(function);
    const auto rootId = ReflectionContext{}.unreflect<int64_t>(encoded);

    auto definitions = writerState->getDefinitions();
    auto parsed = rfl::json::read<rfl::Generic>(definitions.at(rootId));
    ASSERT_TRUE(parsed.has_value());
    auto* object = std::get_if<rfl::Generic::Object>(&parsed->variant());
    ASSERT_NE(object, nullptr);
    (*object)["functionType"] = rfl::Generic{"UNREGISTERED_LOGICAL_FUNCTION"};
    definitions.at(rootId) = rfl::json::write(*parsed);

    const auto unknownState = std::make_shared<SharedPointerDeserializationState>();
    unknownState->addDefinitions(definitions);
    const ReflectionContext unknownReader{unknownState};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(unknownReader.unreflect<LogicalFunction>(encoded)), ErrorCode::CannotDeserialize);
    EXPECT_TRUE(unknownState->getObjects<detail::ErasedLogicalFunction>().empty());
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(unknownReader.unreflect<LogicalFunction>(encoded)), ErrorCode::CannotDeserialize);
}

TEST_F(LogicalPlanTest, TypeInferenceContextPreservesSharedDagNodesAndDistinctInstances)
{
    const auto schema = sourceOp2->getOutputSchema();
    const auto field = schema[testFieldIdentifier];
    ASSERT_TRUE(field.has_value());
    const auto uint64Type = DataTypeProvider::provideDataType(DataType::Type::UINT64);
    const LogicalFunction one = ConstantValueLogicalFunction{uint64Type, "1"};
    const LogicalFunction two = ConstantValueLogicalFunction{uint64Type, "2"};
    const LogicalFunction shared = AddLogicalFunction{FieldAccessLogicalFunction{*field}, one};
    const LogicalFunction distinct = AddLogicalFunction{FieldAccessLogicalFunction{*field}, one};
    ASSERT_NE(shared, distinct);

    const LogicalFunction between = AndLogicalFunction{GreaterEqualsLogicalFunction{shared, one}, LessEqualsLogicalFunction{shared, two}};
    const auto inferredBetween = TypeInferenceContext{schema}.inferType(between);
    EXPECT_EQ(inferredBetween.getChildren().at(0).getChildren().at(0), inferredBetween.getChildren().at(1).getChildren().at(0));

    const LogicalFunction sharedAdd = AddLogicalFunction{shared, one};
    const LogicalFunction disjunction = OrLogicalFunction{EqualsLogicalFunction{sharedAdd, one}, EqualsLogicalFunction{sharedAdd, two}};
    const auto inferredDisjunction = TypeInferenceContext{schema}.inferType(disjunction);
    const auto left = inferredDisjunction.getChildren().at(0).getChildren().at(0);
    const auto right = inferredDisjunction.getChildren().at(1).getChildren().at(0);
    EXPECT_EQ(left, right);
    EXPECT_EQ(left.getChildren().at(0), right.getChildren().at(0));

    const auto sum = TypeInferenceContext{schema}.inferType(AddLogicalFunction{shared, distinct});
    EXPECT_NE(sum.getChildren().at(0), sum.getChildren().at(1));
    EXPECT_EQ(*sum.getChildren().at(0), *sum.getChildren().at(1));
    EXPECT_TRUE(StructuralFunctionEqual{}(sum.getChildren().at(0), sum.getChildren().at(1)));

    const auto projection
        = ProjectionLogicalOperator::create(
              sourceOp2,
              {{Identifier::parse("first"), shared}, {Identifier::parse("second"), shared}, {Identifier::parse("third"), distinct}},
              ProjectionLogicalOperator::Asterisk{false})
              .withChildren({sourceOp2});
    const auto expressions = projection->getProjections();
    ASSERT_EQ(expressions.size(), 3U);
    EXPECT_EQ(expressions.at(0).second, expressions.at(1).second);
    EXPECT_NE(expressions.at(0).second, expressions.at(2).second);
}

TEST_F(LogicalPlanTest, ErasedLogicalFunctionEqualityShortCircuitsSharedSubtrees)
{
    const auto uint64Type = DataTypeProvider::provideDataType(DataType::Type::UINT64);
    const LogicalFunction one = ConstantValueLogicalFunction{uint64Type, "1"};
    const LogicalFunction two = ConstantValueLogicalFunction{uint64Type, "2"};

    /// A depth-64 diamond DAG has 2^64 tree paths; structural comparison only terminates if shared nodes short-circuit on identity.
    constexpr int diamondDepth = 64;
    LogicalFunction diamondDag = one;
    for (int depth = 0; depth < diamondDepth; ++depth)
    {
        diamondDag = AddLogicalFunction{diamondDag, diamondDag};
    }

    EXPECT_EQ(*diamondDag, *diamondDag);
    EXPECT_TRUE(diamondDag.get().equals(diamondDag.get()));

    const LogicalFunction lhs = AddLogicalFunction{diamondDag, one};
    const LogicalFunction rhs = AddLogicalFunction{diamondDag, one};
    const LogicalFunction different = AddLogicalFunction{diamondDag, two};
    ASSERT_NE(lhs, rhs);
    EXPECT_EQ(*lhs, *rhs);
    EXPECT_TRUE(lhs.get().equals(rhs.get()));
    EXPECT_NE(*lhs, *different);

    EXPECT_TRUE(StructuralFunctionEqual{}(LogicalFunction{}, LogicalFunction{}));
    EXPECT_FALSE(StructuralFunctionEqual{}(LogicalFunction{}, one));
    EXPECT_FALSE(StructuralFunctionEqual{}(one, LogicalFunction{}));
}

TEST_F(LogicalPlanTest, ConstantValueAndCastToTypeEqualityDistinguishTypesAndChildren)
{
    const ConstantValueLogicalFunction int32One{DataTypeProvider::provideDataType(DataType::Type::INT32), "1"};
    const ConstantValueLogicalFunction sameInt32One{DataTypeProvider::provideDataType(DataType::Type::INT32), "1"};
    const ConstantValueLogicalFunction uint64One{DataTypeProvider::provideDataType(DataType::Type::UINT64), "1"};
    EXPECT_TRUE(int32One == sameInt32One);
    EXPECT_FALSE(int32One == uint64One);

    const auto int64Type = DataTypeProvider::provideDataType(DataType::Type::INT64);
    const auto float64Type = DataTypeProvider::provideDataType(DataType::Type::FLOAT64);
    const LogicalFunction firstColumn = UnboundFieldAccessLogicalFunction{Identifier::parse("first")};
    const LogicalFunction secondColumn = UnboundFieldAccessLogicalFunction{Identifier::parse("second")};
    EXPECT_TRUE((CastToTypeLogicalFunction{int64Type, firstColumn} == CastToTypeLogicalFunction{int64Type, firstColumn}));
    EXPECT_FALSE((CastToTypeLogicalFunction{int64Type, firstColumn} == CastToTypeLogicalFunction{int64Type, secondColumn}));
    EXPECT_FALSE((CastToTypeLogicalFunction{int64Type, firstColumn} == CastToTypeLogicalFunction{float64Type, firstColumn}));
}

/// NOLINTEND(bugprone-unchecked-optional-access)
