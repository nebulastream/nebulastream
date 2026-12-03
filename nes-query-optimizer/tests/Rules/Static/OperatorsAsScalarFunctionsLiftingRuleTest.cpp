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
#include <Rules/Static/OperatorsAsScalarFunctionsLiftingRule.hpp>

#include <cstddef>
#include <memory>
#include <optional>
#include <utility>
#include <vector>
#include <DataTypes/DataType.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/BooleanFunctions/IsNaNLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/LogicalFunctionProvider.hpp>
#include <Functions/OperatorAsScalarFunction.hpp>
#include <Functions/OperatorAsScalarLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <gtest/gtest.h>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>
#include <OperatorsAsScalarFunctionsRegistry.hpp>
#include <OptimizerTestUtils.hpp>

namespace NES
{
namespace
{
size_t constructedOperators = 0;
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const DataType INTEGER{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};

struct AppendSumAsScalarFunction
{
    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] std::optional<Identifier> inferResultName(const std::vector<LogicalFunction>&) const { return Identifier::parse("sum"); }

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] DataType inferResultType(const std::vector<LogicalFunction>& arguments) const
    {
        if (arguments.size() != 2)
        {
            throw InvalidQuerySyntax("APPEND_SUM expects two arguments");
        }
        auto type = arguments.at(0).getDataType().join(arguments.at(1).getDataType());
        if (!type)
        {
            throw CannotInferSchema("APPEND_SUM argument types cannot be joined");
        }
        return *type;
    }

    /// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
    [[nodiscard]] LogicalOperator createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const
    {
        ++constructedOperators;
        return ProjectionLogicalOperator::create(
            std::move(child),
            {{Identifier::parse("sum"), AddLogicalFunction{arguments.at(0), arguments.at(1)}}},
            ProjectionLogicalOperator::Asterisk{true});
    }
};

static_assert(OperatorAsScalarFunctionConcept<AppendSumAsScalarFunction>);

struct DropsInputFieldsAsScalarFunction
{
    /// NOLINTBEGIN(readability-convert-member-functions-to-static)
    [[nodiscard]] std::optional<Identifier> inferResultName(const std::vector<LogicalFunction>& arguments) const
    {
        return AppendSumAsScalarFunction{}.inferResultName(arguments);
    }

    [[nodiscard]] DataType inferResultType(const std::vector<LogicalFunction>& arguments) const
    {
        return AppendSumAsScalarFunction{}.inferResultType(arguments);
    }

    [[nodiscard]] LogicalOperator createOperator(LogicalOperator child, const std::vector<LogicalFunction>& arguments) const
    {
        return ProjectionLogicalOperator::create(
            std::move(child),
            {{Identifier::parse("sum"), AddLogicalFunction{arguments.at(0), arguments.at(1)}}},
            ProjectionLogicalOperator::Asterisk{false});
    }

    /// NOLINTEND(readability-convert-member-functions-to-static)
};

static_assert(OperatorAsScalarFunctionConcept<DropsInputFieldsAsScalarFunction>);

LogicalFunction one()
{
    return ConstantValueLogicalFunction{INTEGER, "1"};
}

class OperatorsAsScalarFunctionsLiftingRuleTest : public ::testing::Test
{
protected:
    static void SetUpTestSuite()
    {
        ASSERT_TRUE(OperatorsAsScalarFunctionsRegistry::instance().addEntry("APPEND_SUM", AppendSumAsScalarFunction{}));
        ASSERT_TRUE(OperatorsAsScalarFunctionsRegistry::instance().addEntry("CONFLICTING_OPERATOR_FUNCTION", AppendSumAsScalarFunction{}));
        ASSERT_TRUE(
            LogicalFunctionRegistry::instance().addEntry(
                "CONFLICTING_OPERATOR_FUNCTION",
                [](LogicalFunctionRegistryArguments arguments) -> LogicalFunction
                { return AddLogicalFunction{arguments.children.at(0), arguments.children.at(1)}; }));
        ASSERT_TRUE(OperatorsAsScalarFunctionsRegistry::instance().addEntry("DROPS_INPUT_FIELDS", DropsInputFieldsAsScalarFunction{}));
    }

    void SetUp() override { constructedOperators = 0; }

    OptimizerTestUtils utils;
};
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, SynchronousOperatorIsDiscoveredWithoutConstructingIt)
{
    const auto input = utils.createSource("input", {"value"});
    const auto field = input.getOutputSchema()[Identifier::parse("value")].value();
    const auto call = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const auto inferred = TypeInferenceContext{input.getOutputSchema()}.inferType(call);
    EXPECT_EQ(inferred.getDataType(), INTEGER);
    EXPECT_EQ(constructedOperators, 0);
    const LogicalOperator projection
        = ProjectionLogicalOperator::create(input, {{Identifier::parse("result"), inferred}}, ProjectionLogicalOperator::Asterisk{false});
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    EXPECT_EQ(constructedOperators, 1);
    const auto schema = lowered.getRootOperators().front().getOutputSchema();
    ASSERT_EQ(schema.size(), 1);
    EXPECT_EQ(schema[Identifier::parse("result")]->getDataType(), INTEGER);
    for (const auto& op : BFSRange(lowered.getRootOperators().front()))
    {
        EXPECT_FALSE(op.tryGetAs<AsynchronousOperator>());
        if (const auto project = op.tryGetAs<ProjectionLogicalOperator>())
        {
            for (const auto& [name, expression] : project.value()->getProjections())
            {
                static_cast<void>(name);
                for (const auto& function : BFSRange(expression))
                {
                    EXPECT_FALSE(function.tryGetAs<OperatorAsScalarLogicalFunction>());
                }
            }
        }
    }
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, NestedCallsUseOrdinaryOperatorsAndProjections)
{
    const auto input = utils.createSource("input", {"value"});
    const auto field = input.getOutputSchema()[Identifier::parse("value")].value();
    const auto inner = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const auto outer = LogicalFunctionProvider::provide("APPEND_SUM", {inner, one()});
    const LogicalOperator projection
        = ProjectionLogicalOperator::create(input, {{Identifier::parse("result"), outer}}, ProjectionLogicalOperator::Asterisk{false});
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    EXPECT_EQ(constructedOperators, 2);
    EXPECT_TRUE(lowered.getRootOperators().front().getOutputSchema().contains(Identifier::parse("result")));
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, SharedReferencesExecuteOneOperatorButSeparateCallsRemainDistinct)
{
    const auto input = utils.createSource("input", {"value"});
    const auto field = input.getOutputSchema()[Identifier::parse("value")].value();
    const auto shared = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const auto distinct = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const LogicalOperator projection = ProjectionLogicalOperator::create(
        input,
        {{Identifier::parse("first"), shared}, {Identifier::parse("second"), shared}, {Identifier::parse("third"), distinct}},
        ProjectionLogicalOperator::Asterisk{false});
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    EXPECT_EQ(constructedOperators, 2);
    EXPECT_EQ(lowered.getRootOperators().front().getOutputSchema().size(), 3);
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, CollidingInputNamesArePreservedByOrdinaryProjections)
{
    const auto input = utils.createSource("input", {"sum"});
    const auto field = input.getOutputSchema()[Identifier::parse("sum")].value();
    const auto call = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const LogicalOperator projection = ProjectionLogicalOperator::create(
        input,
        {{Identifier::parse("original"), FieldAccessLogicalFunction{field}}, {Identifier::parse("result"), call}},
        ProjectionLogicalOperator::Asterisk{false});
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    const auto output = lowered.getRootOperators().front().getOutputSchema();
    EXPECT_EQ(constructedOperators, 1);
    EXPECT_EQ(output.size(), 2);
    EXPECT_TRUE(output.contains(Identifier::parse("original")));
    EXPECT_TRUE(output.contains(Identifier::parse("result")));
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, ReflectionRetainsSharedCallsWithoutInvokingTheOperatorFactory)
{
    const auto call = LogicalFunctionProvider::provide("APPEND_SUM", {one(), one()});
    const LogicalFunction expression = AddLogicalFunction{call, call};
    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto reflected = ReflectionContext{writerState}.reflect(expression);
    const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto restored = reader.unreflect<LogicalFunction>(reflected);
    EXPECT_EQ(restored.getChildren().at(0), restored.getChildren().at(1));
    EXPECT_TRUE(restored.getChildren().at(0).tryGetAs<OperatorAsScalarLogicalFunction>());
    EXPECT_EQ(constructedOperators, 0);
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, RejectsAnOperatorThatDoesNotForwardItsInputFields)
{
    const auto input = utils.createSource("input", {"value"});
    const auto field = input.getOutputSchema()[Identifier::parse("value")].value();
    const auto call = LogicalFunctionProvider::provide("DROPS_INPUT_FIELDS", {FieldAccessLogicalFunction{field}, one()});
    const LogicalOperator projection
        = ProjectionLogicalOperator::create(input, {{Identifier::parse("result"), call}}, ProjectionLogicalOperator::Asterisk{false});
    EXPECT_THROW(static_cast<void>(OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}})), Exception);
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, ScalarAndOperatorsAsScalarFunctionsRegistrationsMustNotBeAmbiguous)
{
    EXPECT_THROW(static_cast<void>(LogicalFunctionProvider::provide("CONFLICTING_OPERATOR_FUNCTION", {one(), one()})), Exception);
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, IntegerIsNaNPreservesOperandEffectsAndNullability)
{
    const auto source = utils.createSource("input", {"value"});
    const auto valueField = source.getOutputSchema()[Identifier::parse("value")];
    ASSERT_TRUE(valueField.has_value());
    const LogicalFunction isNaN
        = IsNaNLogicalFunction{LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{*valueField}, one()})};

    const auto inferred = TypeInferenceContext{source.getOutputSchema()}.inferType(isNaN);
    ASSERT_EQ(inferred.getChildren().size(), 1U);
    const auto operands = inferred.getChildren().at(0).getChildren();
    ASSERT_EQ(operands.size(), 2U);
    EXPECT_EQ(operands.at(0), operands.at(1));
    EXPECT_TRUE(operands.front().tryGetAs<OperatorAsScalarLogicalFunction>().has_value());
    EXPECT_EQ(constructedOperators, 0U);

    const LogicalOperator selection = SelectionLogicalOperator::create(source, isNaN);
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {selection}});
    EXPECT_EQ(constructedOperators, 1U);

    size_t appendSumProjections = 0;
    for (const auto& op : BFSRange(lowered.getRootOperators().front()))
    {
        if (const auto proj = op.tryGetAs<ProjectionLogicalOperator>(); proj && proj.value()->hasAsterisk())
        {
            ++appendSumProjections;
        }
        if (const auto sel = op.tryGetAs<SelectionLogicalOperator>())
        {
            for (const auto& fn : BFSRange(sel.value()->getPredicate()))
            {
                EXPECT_FALSE(fn.tryGetAs<OperatorAsScalarLogicalFunction>());
            }
        }
    }
    EXPECT_EQ(appendSumProjections, 1U);

    const auto nullableInferred = TypeInferenceContext{Schema<Field, Unordered>{}}.inferType(
        IsNaNLogicalFunction{ConstantValueLogicalFunction{DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}, "1"}});
    EXPECT_TRUE(nullableInferred.getDataType().nullable);
}

TEST_F(OperatorsAsScalarFunctionsLiftingRuleTest, AsteriskExpansionPreservesIntendedOrderWithoutFieldOrderingTrait)
{
    const auto input = utils.createSource("input", {"z", "a"});
    const auto field = input.getOutputSchema()[Identifier::parse("z")].value();
    const auto call = LogicalFunctionProvider::provide("APPEND_SUM", {FieldAccessLogicalFunction{field}, one()});
    const LogicalOperator projection
        = ProjectionLogicalOperator::create(input, {{Identifier::parse("result"), call}}, ProjectionLogicalOperator::Asterisk{true});
    const auto lowered = OperatorsAsScalarFunctionsLiftingRule{}.apply(LogicalPlan{INVALID_QUERY_ID, {projection}});
    const auto rootProjection = lowered.getRootOperators().front().getAs<ProjectionLogicalOperator>();
    const auto projections = rootProjection->getProjections();
    ASSERT_EQ(projections.size(), 3U);
    EXPECT_EQ(projections.at(0).first.getLastName(), Identifier::parse("z"));
    EXPECT_EQ(projections.at(1).first.getLastName(), Identifier::parse("a"));
    EXPECT_EQ(projections.at(2).first.getLastName(), Identifier::parse("result"));
    for (const auto& op : BFSRange(lowered.getRootOperators().front()))
    {
        EXPECT_FALSE(op.getTraitSet().contains<FieldOrderingTrait>());
    }
}
}
