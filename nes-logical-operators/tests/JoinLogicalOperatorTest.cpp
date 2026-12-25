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

#include <array>
#include <cstdint>
#include <ranges>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <utility>

#include <Configurations/ConfigLiteral.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/StreamTableJoinLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Measures/TimeMeasure.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <WindowTypes/Types/TumblingWindow.hpp>

namespace NES
{
namespace
{

/// NOLINTBEGIN(bugprone-unchecked-optional-access)
class JoinLogicalOperatorTest : public ::testing::Test
{
public:
    static constexpr uint64_t TUMBLING_WINDOW_SIZE_MS = 1000;

    static Windowing::TimeBasedWindowType createTumblingWindow()
    {
        return Windowing::TimeBasedWindowType{Windowing::TumblingWindow{Windowing::TimeMeasure(TUMBLING_WINDOW_SIZE_MS)}};
    }

    static Schema<UnqualifiedUnboundField, Ordered> createLeftSchema()
    {
        return Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("left_id"), DataTypeProvider::provideDataType(DataType::Type::UINT64)},
            {Identifier::parse("left_value"), DataTypeProvider::provideDataType(DataType::Type::UINT64)}};
    }

    static Schema<UnqualifiedUnboundField, Ordered> createRightSchema()
    {
        return Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("right_id"), DataTypeProvider::provideDataType(DataType::Type::UINT64)},
            {Identifier::parse("right_value"), DataTypeProvider::provideDataType(DataType::Type::UINT64)}};
    }

    static std::vector<Identifier> leftFieldNames() { return {Identifier::parse("left_id"), Identifier::parse("left_value")}; }

    static std::vector<Identifier> rightFieldNames() { return {Identifier::parse("right_id"), Identifier::parse("right_value")}; }

    static TypedLogicalOperator<SourceDescriptorLogicalOperator>
    makeSource(std::string_view name, const Schema<UnqualifiedUnboundField, Ordered>& schema)
    {
        const auto logical = LogicalSource{Identifier::parse(std::string{name}), schema};
        const Schema<LiteralConfigValue, Ordered> values{
            LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
            LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
            LiteralConfigValue{QualifiedIdentifier::parse("type"), "CSV"}};
        auto configSchema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV")).value();
        auto [generalConfig, pluginConfig, inputFormatterDescriptor, declaredSchema] = configSchema.resolveConfigs(values).value();
        const auto descriptor
            = PhysicalSourceBuilder{std::move(generalConfig), std::move(pluginConfig), std::move(inputFormatterDescriptor)}
                  .build(PhysicalSourceId{1}, *logical.getSchema(), logical.getLogicalSourceName())
                  .value();
        return SourceDescriptorLogicalOperator::create(descriptor);
    }

    /// Build a left_id = right_id equi-join over two file sources. Schema inference happens in the children-ctor, so the returned
    /// operator already has its output schema bound.
    static TypedLogicalOperator<JoinLogicalOperator> buildInferredJoin(JoinLogicalOperator::JoinType joinType)
    {
        const auto leftSource = makeSource("left_src", createLeftSchema());
        const auto rightSource = makeSource("right_src", createRightSchema());

        auto joinFunction = EqualsLogicalFunction{
            FieldAccessLogicalFunction{leftSource->getOutputSchema().getFieldByName(Identifier::parse("left_id")).value()},
            FieldAccessLogicalFunction{rightSource->getOutputSchema().getFieldByName(Identifier::parse("right_id")).value()}};

        auto characteristics = JoinLogicalOperator::createJoinTimeCharacteristic(
            {Windowing::BoundTimeCharacteristic{Windowing::IngestionTimeCharacteristic{}},
             Windowing::BoundTimeCharacteristic{Windowing::IngestionTimeCharacteristic{}}});

        return JoinLogicalOperator::create(
            std::array<LogicalOperator, 2>{leftSource, rightSource},
            joinFunction,
            createTumblingWindow(),
            joinType,
            characteristics.value());
    }

    /// Expected join output schema for the left_src/right_src join, used to declare a matching sink. For outer joins the fields of the side
    /// that may be unmatched become nullable, mirroring JoinLogicalOperator::inferLocalSchema; window START/END are never nullable.
    static Schema<UnqualifiedUnboundField, Ordered> createJoinOutputSchema(const bool leftNullable, const bool rightNullable)
    {
        const auto u64 = DataTypeProvider::provideDataType(DataType::Type::UINT64);
        const auto leftType
            = leftNullable ? DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE) : u64;
        const auto rightType
            = rightNullable ? DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE) : u64;
        return Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("left_id"), leftType},
            {Identifier::parse("left_value"), leftType},
            {Identifier::parse("right_id"), rightType},
            {Identifier::parse("right_value"), rightType},
            {Identifier::parse("START"), u64},
            {Identifier::parse("END"), u64}};
    }

    static SinkDescriptor createSinkDescriptor(const Identifier& sinkName, const Schema<UnqualifiedUnboundField, Ordered>& schema)
    {
        auto resolved = SinkConfigSchema::create(Identifier::parse("file"), Identifier::parse("CSV"))
                            .value()
                            .resolveConfigs(
                                Schema<LiteralConfigValue, Ordered>{
                                    LiteralConfigValue{QualifiedIdentifier::parse("FILE_PATH"), "/dev/null"},
                                    LiteralConfigValue{QualifiedIdentifier::parse("HOST"), "localhost"},
                                    LiteralConfigValue{QualifiedIdentifier::parse("OUTPUT_FORMATTER.TYPE"), "CSV"}})
                            .value();
        auto [generalConfig, sinkSchema, pluginSinkConfig, outputFormatterDescriptor] = std::move(resolved);
        return SinkDescriptor::createNamed(
            INVALID_SINK_ID, sinkName, schema, std::move(generalConfig), std::move(pluginSinkConfig), std::move(outputFormatterDescriptor));
    }
};

TEST_F(JoinLogicalOperatorTest, IsOuterJoin)
{
    EXPECT_TRUE(isOuterJoin(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN));
    EXPECT_TRUE(isOuterJoin(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN));
    EXPECT_TRUE(isOuterJoin(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN));
    EXPECT_FALSE(isOuterJoin(JoinLogicalOperator::JoinType::INNER_JOIN));
    EXPECT_FALSE(isOuterJoin(JoinLogicalOperator::JoinType::CARTESIAN_PRODUCT));
}

TEST_F(JoinLogicalOperatorTest, GetJoinType)
{
    for (const auto joinType :
         {JoinLogicalOperator::JoinType::INNER_JOIN,
          JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_FULL_JOIN})
    {
        const auto join = buildInferredJoin(joinType);
        EXPECT_EQ(join->getJoinType(), joinType);
    }
}

TEST_F(JoinLogicalOperatorTest, LeftOuterJoinMarksRightFieldsNullableAndPreservesLeft)
{
    const auto join = buildInferredJoin(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN);
    const auto outputSchema = join->getOutputSchema();

    for (const auto& fieldName : leftFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing left field: " << fieldName;
        EXPECT_FALSE(outField->getDataType().nullable) << "Left field should not be nullable: " << fieldName;
    }

    for (const auto& fieldName : rightFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing right field: " << fieldName;
        EXPECT_TRUE(outField->getDataType().nullable) << "Right field should be nullable: " << fieldName;
    }
}

TEST_F(JoinLogicalOperatorTest, RightOuterJoinMarksLeftFieldsNullableAndPreservesRight)
{
    const auto join = buildInferredJoin(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN);
    const auto outputSchema = join->getOutputSchema();

    for (const auto& fieldName : leftFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing left field: " << fieldName;
        EXPECT_TRUE(outField->getDataType().nullable) << "Left field should be nullable: " << fieldName;
    }

    for (const auto& fieldName : rightFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing right field: " << fieldName;
        EXPECT_FALSE(outField->getDataType().nullable) << "Right field should not be nullable: " << fieldName;
    }
}

TEST_F(JoinLogicalOperatorTest, FullOuterJoinMarksBothSidesNullable)
{
    const auto join = buildInferredJoin(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN);
    const auto outputSchema = join->getOutputSchema();

    for (const auto& fieldName : leftFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing left field: " << fieldName;
        EXPECT_TRUE(outField->getDataType().nullable) << "Left field should be nullable in FULL JOIN: " << fieldName;
    }

    for (const auto& fieldName : rightFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing right field: " << fieldName;
        EXPECT_TRUE(outField->getDataType().nullable) << "Right field should be nullable in FULL JOIN: " << fieldName;
    }
}

TEST_F(JoinLogicalOperatorTest, InnerJoinDoesNotMarkAnyFieldsNullable)
{
    const auto join = buildInferredJoin(JoinLogicalOperator::JoinType::INNER_JOIN);
    const auto outputSchema = join->getOutputSchema();

    for (const auto& fieldName : leftFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing left field: " << fieldName;
        EXPECT_FALSE(outField->getDataType().nullable) << "Inner join left field should not be nullable: " << fieldName;
    }

    for (const auto& fieldName : rightFieldNames())
    {
        const auto outField = outputSchema.getFieldByName(fieldName);
        ASSERT_TRUE(outField.has_value()) << "Missing right field: " << fieldName;
        EXPECT_FALSE(outField->getDataType().nullable) << "Inner join right field should not be nullable: " << fieldName;
    }
}

TEST_F(JoinLogicalOperatorTest, WindowStartEndFieldsAreNotNullableForOuterJoins)
{
    for (const auto joinType :
         {JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_FULL_JOIN})
    {
        const auto join = buildInferredJoin(joinType);
        const auto outputSchema = join->getOutputSchema();

        const auto startField = outputSchema.getFieldByName(join->getStartField().getFullyQualifiedName());
        ASSERT_TRUE(startField.has_value()) << "Missing window start field";
        EXPECT_FALSE(startField->getDataType().nullable) << "Window START field must never be nullable";

        const auto endField = outputSchema.getFieldByName(join->getEndField().getFullyQualifiedName());
        ASSERT_TRUE(endField.has_value()) << "Missing window end field";
        EXPECT_FALSE(endField->getDataType().nullable) << "Window END field must never be nullable";
    }
}

TEST_F(JoinLogicalOperatorTest, ReflectionRoundTripPreservesOuterJoinTypes)
{
    for (const auto joinType :
         {JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN,
          JoinLogicalOperator::JoinType::OUTER_FULL_JOIN})
    {
        const auto join = buildInferredJoin(joinType);

        const bool leftNullable
            = joinType == JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN || joinType == JoinLogicalOperator::JoinType::OUTER_FULL_JOIN;
        const bool rightNullable
            = joinType == JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN || joinType == JoinLogicalOperator::JoinType::OUTER_FULL_JOIN;
        const auto sinkDescriptor
            = createSinkDescriptor(Identifier::parse("test_sink"), createJoinOutputSchema(leftNullable, rightNullable));
        const auto sinkOp = SinkLogicalOperator::create(sinkDescriptor).withChildrenUnsafe({join});
        const LogicalPlan plan{QueryId{1}, {sinkOp->withInferredSchema()}};

        const auto serialized = QueryPlanSerializationUtil::serializeQueryPlan(plan);
        const auto restored = QueryPlanSerializationUtil::deserializeQueryPlan(serialized);

        const auto joins = getOperatorByType<JoinLogicalOperator>(restored);
        ASSERT_EQ(joins.size(), 1U);
        EXPECT_EQ(joins[0]->getJoinType(), joinType);
        EXPECT_NE(joins[0]->getJoinType(), JoinLogicalOperator::JoinType::INNER_JOIN);
    }
}

TEST_F(JoinLogicalOperatorTest, ReflectionRoundTripPreservesStreamTableJoinInputs)
{
    const auto stream = makeSource("stream", createLeftSchema());
    const auto table = makeSource("lookup", createRightSchema());
    const auto join = StreamTableJoinLogicalOperator::create(
        std::array<LogicalOperator, 2>{stream, table},
        EqualsLogicalFunction{
            FieldAccessLogicalFunction{stream->getOutputSchema().getFieldByName(Identifier::parse("left_id")).value()},
            FieldAccessLogicalFunction{table->getOutputSchema().getFieldByName(Identifier::parse("right_id")).value()}});
    const auto schema = unbind(join->getOutputSchema()) | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
    const auto sink = SinkLogicalOperator::create(join, createSinkDescriptor(Identifier::parse("test_sink"), schema));
    const LogicalPlan plan{QueryId{1}, {sink}};

    const auto restored = QueryPlanSerializationUtil::deserializeQueryPlan(QueryPlanSerializationUtil::serializeQueryPlan(plan));
    const auto joins = getOperatorByType<StreamTableJoinLogicalOperator>(restored);
    ASSERT_EQ(joins.size(), 1U);
    const auto& restoredJoin = joins.front();
    EXPECT_EQ(*restoredJoin, *join);
    EXPECT_EQ(restoredJoin->getStreamChild().getId(), stream.getId());
    EXPECT_EQ(restoredJoin->getTableChild().getId(), table.getId());
    const auto keys = restoredJoin->getJoinFunction().getChildren();
    ASSERT_EQ(keys.size(), 2U);
    EXPECT_EQ(keys.front().getAs<FieldAccessLogicalFunction>()->getField().getProducedBy(), restoredJoin->getStreamChild());
    EXPECT_EQ(keys.back().getAs<FieldAccessLogicalFunction>()->getField().getProducedBy(), restoredJoin->getTableChild());
}

TEST_F(JoinLogicalOperatorTest, ReflectionRoundTripPreservesSharedOperatorAndFieldProducerIdentity)
{
    const auto sharedSource = makeSource("shared_src", createLeftSchema());
    const auto idField = sharedSource->getOutputSchema().getFieldByName(Identifier::parse("left_id")).value();
    const auto valueField = sharedSource->getOutputSchema().getFieldByName(Identifier::parse("left_value")).value();

    const auto leftBranch = SelectionLogicalOperator::create(
        sharedSource, EqualsLogicalFunction{FieldAccessLogicalFunction{idField}, FieldAccessLogicalFunction{valueField}});
    const auto rightBranch = SelectionLogicalOperator::create(
        sharedSource, EqualsLogicalFunction{FieldAccessLogicalFunction{valueField}, FieldAccessLogicalFunction{idField}});
    const auto merged = UnionLogicalOperator::create({leftBranch, rightBranch});
    const auto sinkDescriptor = createSinkDescriptor(Identifier::parse("diamond_sink"), createLeftSchema());
    const auto sinkOp = SinkLogicalOperator::create(merged, sinkDescriptor);
    const LogicalPlan plan{QueryId{1}, {sinkOp}};

    const auto serialized = QueryPlanSerializationUtil::serializeQueryPlan(plan);
    const auto restored = QueryPlanSerializationUtil::deserializeQueryPlan(serialized);

    const auto unions = getOperatorByType<UnionLogicalOperator>(restored);
    ASSERT_EQ(unions.size(), 1U);
    const auto branches = unions.front()->getChildren();
    ASSERT_EQ(branches.size(), 2U);
    const auto restoredLeft = branches[0].getAs<SelectionLogicalOperator>();
    const auto restoredRight = branches[1].getAs<SelectionLogicalOperator>();
    EXPECT_EQ(restoredLeft->getChild(), restoredRight->getChild());
    EXPECT_EQ(restoredLeft->getChild().getId(), sharedSource.getId());

    const auto leftPredicate = restoredLeft->getPredicate().getAs<EqualsLogicalFunction>();
    const auto leftAccessed = leftPredicate->getChildren().front().getAs<FieldAccessLogicalFunction>()->getField();
    EXPECT_EQ(leftAccessed.getProducedBy(), restoredLeft->getChild());
}

/// NOLINTEND(bugprone-unchecked-optional-access)

}
}
