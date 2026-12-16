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

#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/ConditionalLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Operators/Sources/SourceNameLogicalOperator.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
LogicalFunction constant(const DataType::Type type, const std::string& value)
{
    return ConstantValueLogicalFunction{DataTypeProvider::provideDataType(type), value};
}
}

TEST(ConditionalLogicalFunctionTest, InferDataTypeSimpleTwoWay)
{
    const auto source = SourceNameLogicalOperator::create(Identifier::parse("stream"));
    const auto flag = Identifier::parse("flag");
    const auto value = Identifier::parse("value");
    const auto type = DataTypeProvider::provideDataType(DataType::Type::INT32);
    const Schema<Field, Unordered> schema{
        Field{source, flag, DataTypeProvider::provideDataType(DataType::Type::BOOLEAN)}, Field{source, value, type}};
    const ConditionalLogicalFunction function{
        {UnboundFieldAccessLogicalFunction{flag}, UnboundFieldAccessLogicalFunction{value}, constant(DataType::Type::INT32, "0")}};
    const auto inferred = function.withInferredDataType(schema);
    EXPECT_EQ(inferred.getType(), "Conditional");
    EXPECT_EQ(inferred.getDataType(), type);
}

TEST(ConditionalLogicalFunctionTest, InferDataTypeMultiBranch)
{
    const ConditionalLogicalFunction function{
        {constant(DataType::Type::BOOLEAN, "true"),
         constant(DataType::Type::VARSIZED, "A"),
         constant(DataType::Type::BOOLEAN, "false"),
         constant(DataType::Type::VARSIZED, "B"),
         constant(DataType::Type::VARSIZED, "C")}};
    const auto inferred = function.withInferredDataType({});
    EXPECT_TRUE(inferred.getDataType().isType(DataType::Type::VARSIZED));
}

TEST(ConditionalLogicalFunctionTest, InferDataTypeFromDefault)
{
    const auto fallback = constant(DataType::Type::FLOAT32, "0.0");
    const ConditionalLogicalFunction function{
        {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::FLOAT32, "1.5"), fallback}};
    EXPECT_EQ(function.withInferredDataType({}).getDataType(), fallback.getDataType());
}

TEST(ConditionalLogicalFunctionTest, RejectsEvenNumberOfChildren)
{
    const LogicalFunctionRegistryArguments arguments{
        .children = {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::VARSIZED, "yes")}};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(ConditionalLogicalFunction::createConditional(arguments)), ErrorCode::CannotDeserialize);
}

TEST(ConditionalLogicalFunctionTest, RejectsTooFewChildren)
{
    const LogicalFunctionRegistryArguments arguments{.children = {constant(DataType::Type::VARSIZED, "x")}};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(ConditionalLogicalFunction::createConditional(arguments)), ErrorCode::CannotDeserialize);
}

/// A multi-branch function survives a reflection round-trip unchanged.
TEST(ConditionalLogicalFunctionTest, SerializeDeserializeRoundtrip)
{
    const auto original = LogicalFunction{ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"),
         constant(DataType::Type::VARSIZED, "A"),
         constant(DataType::Type::BOOLEAN, "false"),
         constant(DataType::Type::VARSIZED, "B"),
         constant(DataType::Type::VARSIZED, "C")}}};

    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto reflected = ReflectionContext{writerState}.reflect(original);
    const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto deserialized = reader.unreflect<LogicalFunction>(reflected);
    EXPECT_TRUE(*original == *deserialized);
}

/// Two functions built from identical children compare equal.
TEST(ConditionalLogicalFunctionTest, EqualityIdentical)
{
    const auto lhs = ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::INT32, "1"), constant(DataType::Type::INT32, "0")}};
    const auto rhs = ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::INT32, "1"), constant(DataType::Type::INT32, "0")}};
    EXPECT_TRUE(lhs == rhs);
}

/// Functions differing in a single child do not compare equal.
TEST(ConditionalLogicalFunctionTest, EqualityDifferent)
{
    const auto lhs = ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::INT32, "1"), constant(DataType::Type::INT32, "0")}};
    const auto rhs = ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"), constant(DataType::Type::INT32, "2"), constant(DataType::Type::INT32, "0")}};
    EXPECT_FALSE(lhs == rhs);
}

/// explain() renders function-call syntax; the SQL parser has no CASE WHEN syntax yet, so the plan renderer
/// (and therefore an EXPLAIN systest) never surfaces this form for the projected expression.
TEST(ConditionalLogicalFunctionTest, ExplainUsesFunctionCallForm)
{
    const auto function = ConditionalLogicalFunction{
        {constant(DataType::Type::BOOLEAN, "true"),
         constant(DataType::Type::VARSIZED, "r1"),
         constant(DataType::Type::VARSIZED, "fallback")}};
    const auto explanation = function.explain(ExplainVerbosity::Short);
    EXPECT_TRUE(explanation.starts_with("Conditional("));
    EXPECT_EQ(explanation.find("CASE"), std::string::npos);
    EXPECT_EQ(explanation.find("WHEN"), std::string::npos);
}

}
