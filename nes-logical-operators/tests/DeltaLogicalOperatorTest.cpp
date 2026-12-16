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

#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <Configurations/ConfigLiteral.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/DeltaLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

using namespace NES;

namespace
{
LogicalOperator makeSource(const Schema<UnqualifiedUnboundField, Ordered>& schema)
{
    const LogicalSource source{Identifier::parse("stream"), schema};
    const Schema<LiteralConfigValue, Ordered> values{
        LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
        LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
        LiteralConfigValue{QualifiedIdentifier::parse("type"), "CSV"}};
    const auto config = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV")).value();
    auto [general, plugin, formatter, declaredSchema] = config.resolveConfigs(values).value();
    auto descriptor = PhysicalSourceBuilder{std::move(general), std::move(plugin), std::move(formatter)}
                          .build(PhysicalSourceId{1}, *source.getSchema(), source.getLogicalSourceName())
                          .value();
    return SourceDescriptorLogicalOperator::create(std::move(descriptor));
}

DeltaLogicalOperator::DeltaExpression expression(const std::string& alias, const std::string& field)
{
    return {Identifier::parse(alias), UnboundFieldAccessLogicalFunction{Identifier::parse(field)}};
}

TypedLogicalOperator<DeltaLogicalOperator> makeDelta(std::vector<DeltaLogicalOperator::DeltaExpression> exprs)
{
    return TypedLogicalOperator<DeltaLogicalOperator>{std::move(exprs)};
}
}

class DeltaLogicalOperatorTest : public ::testing::Test
{
protected:
    const LogicalOperator inputSource = makeSource(
        {UnqualifiedUnboundField{Identifier::parse("id"), DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("value"), DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("timestamp"), DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}}});
};

/// Schema inference with a single aliased delta expression should pass through all input fields and append the delta field.
TEST_F(DeltaLogicalOperatorTest, InferSchemaWithAlias)
{
    const auto deltaOp = makeDelta({
        expression("delta_value", "value"),
    });

    const auto inferred = deltaOp.withChildren({inputSource});
    const auto outputSchema = inferred.getOutputSchema();

    EXPECT_EQ(outputSchema.size(), 4u);
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("id")));
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("value")));
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("timestamp")));
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("delta_value")));

    /// Original fields keep their types
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("id"))->getDataType().isType(DataType::Type::UINT64));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("value"))->getDataType().isType(DataType::Type::UINT64));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("timestamp"))->getDataType().isType(DataType::Type::UINT64));

    /// Delta field should be signed
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_value"))->getDataType().isType(DataType::Type::INT64));
}

/// Schema inference with multiple delta expressions should append all aliased delta fields.
TEST_F(DeltaLogicalOperatorTest, InferSchemaMultipleDeltaExpressions)
{
    const auto deltaOp = makeDelta({
        expression("delta_id", "id"),
        expression("delta_value", "value"),
    });

    const auto inferred = deltaOp.withChildren({inputSource});
    const auto outputSchema = inferred.getOutputSchema();

    EXPECT_EQ(outputSchema.size(), 5u);
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("delta_id")));
    EXPECT_TRUE(outputSchema.contains(Identifier::parse("delta_value")));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_id"))->getDataType().isType(DataType::Type::INT64));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_value"))->getDataType().isType(DataType::Type::INT64));

    /// Original fields unchanged
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("id"))->getDataType().isType(DataType::Type::UINT64));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("value"))->getDataType().isType(DataType::Type::UINT64));
}

/// Delta on float fields should preserve the float type since floats are already signed.
TEST_F(DeltaLogicalOperatorTest, InferSchemaFloatField)
{
    const LogicalOperator floatSource = makeSource(
        {UnqualifiedUnboundField{Identifier::parse("temperature"), DataType{DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("timestamp"), DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}}});

    const auto deltaOp = makeDelta({
        expression("delta_temp", "temperature"),
    });

    const auto inferred = deltaOp.withChildren({floatSource});
    const auto outputSchema = inferred.getOutputSchema();

    EXPECT_EQ(outputSchema.size(), 3u);
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_temp"))->getDataType().isType(DataType::Type::FLOAT64));
}

/// Delta on a field with a smaller integer type should produce the corresponding signed type.
TEST_F(DeltaLogicalOperatorTest, InferSchemaSmallIntegerTypes)
{
    const LogicalOperator smallSource = makeSource(
        {UnqualifiedUnboundField{Identifier::parse("a"), DataType{DataType::Type::UINT8, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("b"), DataType{DataType::Type::UINT16, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("c"), DataType{DataType::Type::UINT32, DataType::NULLABLE::NOT_NULLABLE}},
         UnqualifiedUnboundField{Identifier::parse("d"), DataType{DataType::Type::INT32, DataType::NULLABLE::NOT_NULLABLE}}});

    const auto deltaOp = makeDelta({
        expression("delta_a", "a"),
        expression("delta_b", "b"),
        expression("delta_c", "c"),
        expression("delta_d", "d"),
    });

    const auto inferred = deltaOp.withChildren({smallSource});
    const auto outputSchema = inferred.getOutputSchema();

    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_a"))->getDataType().isType(DataType::Type::INT8));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_b"))->getDataType().isType(DataType::Type::INT16));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_c"))->getDataType().isType(DataType::Type::INT32));
    EXPECT_TRUE(outputSchema.getFieldByName(Identifier::parse("delta_d"))->getDataType().isType(DataType::Type::INT32));
}

/// Delta should reject non-numeric field types.
TEST_F(DeltaLogicalOperatorTest, InferSchemaRejectsNonNumericType)
{
    const LogicalOperator boolSource = makeSource(
        {UnqualifiedUnboundField{Identifier::parse("flag"), DataType{DataType::Type::BOOLEAN, DataType::NULLABLE::NOT_NULLABLE}}});

    const auto deltaOp = makeDelta({
        expression("delta_flag", "flag"),
    });

    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(deltaOp.withChildren({boolSource})), ErrorCode::CannotInferSchema);
}

/// Delta should reject empty input schemas.
TEST_F(DeltaLogicalOperatorTest, InferSchemaRejectsEmptyInput)
{
    const auto deltaOp = makeDelta({
        expression("delta_value", "value"),
    });

    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(deltaOp.withInferredSchema()), ErrorCode::CannotInferSchema);
}

/// Delta satisfies the LogicalOperatorConcept and can be wrapped in a LogicalOperator.
TEST_F(DeltaLogicalOperatorTest, WrapsInLogicalOperator)
{
    const auto deltaOp = makeDelta({
        expression("delta_value", "value"),
    });

    LogicalOperator op{deltaOp};
    EXPECT_EQ(op.getName(), "Delta");

    const auto retrieved = op.tryGetAs<DeltaLogicalOperator>();
    ASSERT_TRUE(retrieved.has_value());
    EXPECT_EQ(retrieved->get().getDeltaExpressions().size(), 1u);
}

/// Explain should produce a readable string for debugging.
TEST_F(DeltaLogicalOperatorTest, Explain)
{
    const auto deltaOp = makeDelta({
        expression("delta_value", "value"),
    });

    const auto inferred = deltaOp.withChildren({inputSource});
    LogicalOperator op{inferred};

    const auto explanation = op.explain(ExplainVerbosity::Short);
    EXPECT_NE(explanation.find("DELTA"), std::string::npos);
    EXPECT_NE(explanation.find("VALUE"), std::string::npos);
    EXPECT_NE(explanation.find("DELTA_VALUE"), std::string::npos);
}

/// Equal operators constructed the same way should compare equal.
TEST_F(DeltaLogicalOperatorTest, EqualityIdenticalOperators)
{
    const auto a = makeDelta({expression("delta_value", "value")});
    const auto b = makeDelta({expression("delta_value", "value")});

    const auto inferredA = a.withChildren({inputSource});
    const auto inferredB = b.withChildren({inputSource});

    EXPECT_TRUE(inferredA.get() == inferredB.get());
}

/// Operators with different delta expressions should not compare equal.
TEST_F(DeltaLogicalOperatorTest, EqualityDifferentExpressions)
{
    const auto a = makeDelta({expression("delta_value", "value")}).withChildren({inputSource});
    const auto b = makeDelta({expression("delta_id", "id")}).withChildren({inputSource});

    EXPECT_FALSE(a.get() == b.get());
}

/// Operators with different schemas should not compare equal.
TEST_F(DeltaLogicalOperatorTest, EqualityDifferentSchemas)
{
    const LogicalOperator otherSource
        = makeSource({UnqualifiedUnboundField{Identifier::parse("x"), DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE}}});

    const auto a = makeDelta({expression("delta_value", "value")}).withChildren({inputSource});
    const auto b = makeDelta({expression("delta_x", "x")}).withChildren({otherSource});

    EXPECT_FALSE(a.get() == b.get());
}

/// Serialize then deserialize should produce an equal operator.
TEST_F(DeltaLogicalOperatorTest, SerializeDeserializeRoundtrip)
{
    const auto cases = std::vector<TypedLogicalOperator<DeltaLogicalOperator>>{
        /// Single aliased expression
        makeDelta({expression("delta_value", "value")}),
        /// Multiple aliased expressions
        makeDelta({
            expression("delta_id", "id"),
            expression("delta_value", "value"),
        }),
    };

    for (const auto& deltaOp : cases)
    {
        const auto original = LogicalOperator{deltaOp.withChildren({inputSource})};

        const auto writer = std::make_shared<SharedPointerSerializationState>();
        const auto reflected = ReflectionContext{writer}.reflect(original);
        const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writer)};
        const auto deserialized = reader.unreflect<LogicalOperator>(reflected);

        ASSERT_TRUE(deserialized.tryGetAs<DeltaLogicalOperator>().has_value());
        EXPECT_EQ(original.explain(ExplainVerbosity::Short), deserialized.explain(ExplainVerbosity::Short));
        EXPECT_EQ(unbind(original.getOutputSchema()), unbind(deserialized.getOutputSchema()));
    }
}
