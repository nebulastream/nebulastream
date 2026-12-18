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
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/LogicalFunctionProvider.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Semantic/TypeInferenceRule.hpp>
#include <Rules/Static/OperatorsAsScalarFunctionsLiftingRule.hpp> /// NOLINT(misc-include-cleaner) Used inside #ifdef INFERENCE_TEST_DATA.
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <Catalog.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>
#include <OptimizerTestUtils.hpp>

#ifdef INFERENCE_TEST_DATA
namespace NES
{
namespace
{
/// NOLINTBEGIN(bugprone-unchecked-optional-access)
class TestModelCatalog final : public Catalog
{
public:
    void registerModel(std::string name, const std::filesystem::path& path, const ModelSchema& schema)
    {
        auto model = RegisteredModel::create(name, path, schema);
        models.emplace(std::move(name), std::move(model));
    }

    [[nodiscard]] std::unordered_set<SourceDescriptor> resolveSource(const Identifier&) const override
    {
        INVARIANT(false, "Unexpected resolveSource call");
        std::unreachable();
    }

    SourceDescriptor createAnonymousSource(
        ConnectorKind,
        Schema<UnqualifiedUnboundField, Ordered>,
        GeneralSourceConfig,
        PluginSourceConfiguration,
        InputFormatterDescriptor) override
    {
        INVARIANT(false, "Unexpected createAnonymousSource call");
        std::unreachable();
    }

    [[nodiscard]] SinkDescriptor getSinkDescriptor(const Identifier&) const override
    {
        INVARIANT(false, "Unexpected getSinkDescriptor call");
        std::unreachable();
    }

    SinkDescriptor
    createAnonymousSink(ConnectorKind, AnonymousSinkSchema, GeneralSinkConfig, PluginSinkConfiguration, OutputFormatterDescriptor) override
    {
        INVARIANT(false, "Unexpected createAnonymousSink call");
        std::unreachable();
    }

    [[nodiscard]] PlacementTopology getPlacementTopology() const override
    {
        INVARIANT(false, "Unexpected getPlacementTopology call");
        std::unreachable();
    }

    [[nodiscard]] RegisteredModel getModel(std::string_view name) const override
    {
        if (const auto found = models.find(std::string{name}); found != models.end())
        {
            return found->second;
        }
        throw UnknownModelName("Model '{}' is not registered", name);
    }

    [[nodiscard]] bool containsQuery(const Identifier&) const override { return false; }

private:
    std::unordered_map<std::string, RegisteredModel> models;
};

std::shared_ptr<Catalog> makeTestCatalog()
{
    auto catalog = std::make_shared<TestModelCatalog>();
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
    std::shared_ptr<Catalog> catalog = makeTestCatalog();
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
    const auto lifted = OperatorsAsScalarFunctionsLiftingRule{}.apply(typed);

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
    const auto lifted = OperatorsAsScalarFunctionsLiftingRule{}.apply(typed);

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
