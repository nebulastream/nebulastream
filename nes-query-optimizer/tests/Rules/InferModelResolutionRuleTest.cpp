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

#include <Rules/Semantic/InferModelResolutionRule.hpp>

#include <cstddef>
#include <filesystem>
#include <memory>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/LogicalFunctionProvider.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Semantic/TypeInferenceRule.hpp>
#include <Rules/Static/OperatorFunctionLiftingRule.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <ModelCatalog.hpp>
#include <OptimizerTestUtils.hpp>
#include <QueryId.hpp>

#ifdef INFERENCE_TEST_DATA
namespace NES
{
namespace
{
/// NOLINTBEGIN(bugprone-unchecked-optional-access)
std::shared_ptr<ModelCatalog> makeTestCatalog()
{
    auto catalog = std::make_shared<ModelCatalog>();
    catalog->registerModel(
        Identifier::parse("single_out").asCanonicalString(),
        std::filesystem::path{INFERENCE_TEST_DATA} / "tiny_1_to_1.onnx",
        ModelSchema{
            .inputs = Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32}},
            .outputs
            = Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("prediction"), DataType::Type::FLOAT32}}});
    catalog->registerModel(
        Identifier::parse("two_out").asCanonicalString(),
        std::filesystem::path{INFERENCE_TEST_DATA} / "tiny_1_to_2.onnx",
        ModelSchema{
            .inputs = Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32}},
            .outputs = Schema<UnqualifiedUnboundField, Ordered>{
                UnqualifiedUnboundField{Identifier::parse("out_0"), DataType::Type::FLOAT32},
                UnqualifiedUnboundField{Identifier::parse("out_1"), DataType::Type::FLOAT32}}});
    return catalog;
}

class InferModelResolutionRuleTest : public ::testing::Test
{
public:
    OptimizerTestUtils utils;
    std::shared_ptr<ModelCatalog> catalog = makeTestCatalog();
};

TEST_F(InferModelResolutionRuleTest, ResolvesAndLiftsScalarInferModelWithExpressionArgumentAndDefaultOutputName)
{
    const auto source = utils.createSource(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("x"), DataType::Type::FLOAT32}});
    const LogicalFunction modelIdent = UnboundFieldAccessLogicalFunction{Identifier::parse("single_out")};
    const LogicalFunction argExpr = AddLogicalFunction{
        UnboundFieldAccessLogicalFunction{Identifier::parse("x")},
        ConstantValueLogicalFunction{DataType{DataType::Type::FLOAT32, DataType::NULLABLE::NOT_NULLABLE}, "1.0"}};
    const auto call = LogicalFunctionProvider::provide("INFER_MODEL", {modelIdent, argExpr});

    const LogicalOperator projection
        = ProjectionLogicalOperator::create({{Identifier::parse("__operator_output_0"), call}}, ProjectionLogicalOperator::Asterisk{false})
              .withChildrenUnsafe({source});

    const auto resolved = InferModelResolutionRule{catalog}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    const auto typed = TypeInferenceRule{}.apply(resolved);
    const auto lifted = OperatorFunctionLiftingRule{}.apply(typed);

    const auto rootSchema = lifted.getRootOperators().front().getOutputSchema();
    ASSERT_EQ(rootSchema.size(), 1U);
    ASSERT_TRUE(rootSchema[Identifier::parse("prediction")].has_value());
    EXPECT_EQ(rootSchema[Identifier::parse("prediction")]->getDataType().type, DataType::Type::FLOAT32);

    size_t inferModelCount = 0;
    for (const auto& op : BFSRange(lifted.getRootOperators().front()))
    {
        if (op.tryGetAs<InferModelLogicalOperator>())
        {
            ++inferModelCount;
        }
    }
    EXPECT_EQ(inferModelCount, 1U);
}

TEST_F(InferModelResolutionRuleTest, SharedScalarInferModelCallLiftsToSingleOperator)
{
    const auto source = utils.createSource(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("x"), DataType::Type::FLOAT32}});
    const LogicalFunction modelLiteral
        = ConstantValueLogicalFunction{DataType{DataType::Type::UNDEFINED, DataType::NULLABLE::NOT_NULLABLE}, "'single_out'"};
    const auto sharedCall
        = LogicalFunctionProvider::provide("INFER_MODEL", {modelLiteral, UnboundFieldAccessLogicalFunction{Identifier::parse("x")}});
    const LogicalFunction doubled = AddLogicalFunction{sharedCall, sharedCall};

    const LogicalOperator projection
        = ProjectionLogicalOperator::create({{Identifier::parse("doubled"), doubled}}, ProjectionLogicalOperator::Asterisk{false})
              .withChildrenUnsafe({source});

    const auto resolved = InferModelResolutionRule{catalog}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    const auto typed = TypeInferenceRule{}.apply(resolved);
    const auto lifted = OperatorFunctionLiftingRule{}.apply(typed);

    size_t inferModelCount = 0;
    for (const auto& op : BFSRange(lifted.getRootOperators().front()))
    {
        if (op.tryGetAs<InferModelLogicalOperator>())
        {
            ++inferModelCount;
        }
    }
    EXPECT_EQ(inferModelCount, 1U);
}

TEST_F(InferModelResolutionRuleTest, RejectsUnknownMultiOutputAndWrongArityModels)
{
    const auto source = utils.createSource(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("x"), DataType::Type::FLOAT32}});
    const LogicalFunction xField = UnboundFieldAccessLogicalFunction{Identifier::parse("x")};

    const auto makePlan = [&](const std::vector<LogicalFunction>& args)
    {
        const auto call = LogicalFunctionProvider::provide("INFER_MODEL", args);
        const LogicalOperator proj
            = ProjectionLogicalOperator::create({{Identifier::parse("res"), call}}, ProjectionLogicalOperator::Asterisk{false})
                  .withChildrenUnsafe({source});
        return LogicalPlan{INVALID_QUERY_ID, {proj}};
    };

    ASSERT_EXCEPTION_ERRORCODE(
        (void)InferModelResolutionRule{catalog}.apply(
            makePlan({UnboundFieldAccessLogicalFunction{Identifier::parse("missing_model")}, xField})),
        ErrorCode::UnknownModelName);

    ASSERT_EXCEPTION_ERRORCODE(
        (void)InferModelResolutionRule{catalog}.apply(makePlan({UnboundFieldAccessLogicalFunction{Identifier::parse("two_out")}, xField})),
        ErrorCode::InvalidQuerySyntax);

    ASSERT_EXCEPTION_ERRORCODE(
        (void)InferModelResolutionRule{catalog}.apply(
            makePlan({UnboundFieldAccessLogicalFunction{Identifier::parse("single_out")}, xField, xField})),
        ErrorCode::InvalidQuerySyntax);
}

/// NOLINTEND(bugprone-unchecked-optional-access)
}
}
#endif
