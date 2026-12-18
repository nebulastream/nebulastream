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
#include <HttpCallLogicalOperator.hpp>

#include <concepts>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <Configurations/ConfigLiteral.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/AsyncLoweringContext.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/QueryPlanSerializationUtil.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <gtest/gtest.h>
#include <AsyncOperatorLoweringRegistry.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const DataType text{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE};

LogicalOperator child(Schema<UnqualifiedUnboundField, Ordered> schema)
{
    const auto logical = LogicalSource{Identifier::parse("http_input"), std::move(schema)};
    const Schema<LiteralConfigValue, Ordered> values{
        LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
        LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
        LiteralConfigValue{QualifiedIdentifier::parse("type"), "CSV"}};
    auto configSchema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV")).value();
    auto [generalConfig, pluginConfig, inputFormatterDescriptor, declaredSchema] = configSchema.resolveConfigs(values).value();
    const auto descriptor = PhysicalSourceBuilder{std::move(generalConfig), std::move(pluginConfig), std::move(inputFormatterDescriptor)}
                                .build(PhysicalSourceId{1}, *logical.getSchema(), logical.getLogicalSourceName())
                                .value();
    return SourceDescriptorLogicalOperator::create(descriptor);
}

LogicalOperator child()
{
    return child(Schema<UnqualifiedUnboundField, Ordered>{});
}

TypedLogicalOperator<HttpCallLogicalOperator> call()
{
    return HttpCallLogicalOperator::create(
        child(), ConstantValueLogicalFunction{text, "body"}, ConstantValueLogicalFunction{text, "http://localhost/"});
}
}

TEST(HttpCallLogicalOperatorTest, DirectCreationAndValueRewritesPreserveConcreteType)
{
    auto op = call();
    static_assert(std::same_as<decltype(op->withChildren(op->getChildren())), HttpCallLogicalOperator>);
    static_assert(std::same_as<decltype(op->withChildrenUnsafe(op->getChildren())), HttpCallLogicalOperator>);
    static_assert(std::same_as<decltype(op->withInferredSchema()), HttpCallLogicalOperator>);
    static_assert(std::same_as<decltype(op->withTraitSet(TraitSet{})), HttpCallLogicalOperator>);

    EXPECT_EQ(op->getName(), "HttpCall");
    EXPECT_EQ(op->getBody().getDataType(), text);
    EXPECT_EQ(op->getUrl().getDataType(), text);
    EXPECT_TRUE(op->getOutputSchema()[Identifier::parse("response")].has_value());
    EXPECT_TRUE(LogicalOperator{op}.tryGetAs<AsynchronousOperator>().has_value());
    EXPECT_TRUE(LogicalOperator{op.withChildren(op->getChildren())}.tryGetAs<HttpCallLogicalOperator>().has_value());
}

TEST(HttpCallLogicalOperatorTest, FieldInputsRemainWiredAndOtherFieldsAreForwarded)
{
    const auto bodyName = Identifier::parse("body");
    const auto forwardedName = Identifier::parse("forwarded");
    const DataType nullableInteger{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
    const auto input = child(Schema<UnqualifiedUnboundField, Ordered>{{bodyName, text}, {forwardedName, nullableInteger}});
    const auto body = input.getOutputSchema()[bodyName].value();
    const auto op
        = HttpCallLogicalOperator::create(input, FieldAccessLogicalFunction{body}, ConstantValueLogicalFunction{text, "http://localhost/"});
    EXPECT_EQ(op->getChild(), input);
    EXPECT_EQ(op->getBody().getAs<FieldAccessLogicalFunction>()->getField(), body);
    const auto schema = op->getOutputSchema();
    EXPECT_EQ(schema.size(), 3U);
    const auto bodyOutput = schema[bodyName];
    const auto forwardedOutput = schema[forwardedName];
    const auto resultOutput = schema[Identifier::parse("response")];
    ASSERT_TRUE(bodyOutput);
    ASSERT_TRUE(forwardedOutput);
    ASSERT_TRUE(resultOutput);
    EXPECT_EQ(bodyOutput->getDataType(), text);
    EXPECT_EQ(forwardedOutput->getDataType(), nullableInteger);
    EXPECT_EQ(resultOutput->getDataType(), text);
}

TEST(HttpCallLogicalOperatorTest, RepeatedOperatorsUseAnOrdinaryProjectionForResultRenaming)
{
    const auto responseName = Identifier::parse("response");
    const auto firstName = Identifier::parse("first");
    const auto secondName = Identifier::parse("second");
    const auto first = call();
    const auto response = first->getOutputSchema()[responseName].value();
    const LogicalFunction url = ConstantValueLogicalFunction{text, "http://localhost/next"};
    EXPECT_THROW(static_cast<void>(HttpCallLogicalOperator::create(first, FieldAccessLogicalFunction{response}, url)), Exception);

    const auto renamed = ProjectionLogicalOperator::create(
        first, {{firstName, FieldAccessLogicalFunction{response}}}, ProjectionLogicalOperator::Asterisk{false});
    const auto preservedFirst = renamed->getOutputSchema()[firstName].value();
    const auto second = HttpCallLogicalOperator::create(renamed, FieldAccessLogicalFunction{preservedFirst}, url);
    const auto secondResponse = second->getOutputSchema()[responseName].value();
    const auto projected = ProjectionLogicalOperator::create(
        second,
        {{firstName, FieldAccessLogicalFunction{second->getOutputSchema()[firstName].value()}},
         {secondName, FieldAccessLogicalFunction{secondResponse}}},
        ProjectionLogicalOperator::Asterisk{false});
    const auto schema = projected->getOutputSchema();
    EXPECT_EQ(schema.size(), 2U);
    EXPECT_TRUE(schema[firstName]);
    EXPECT_TRUE(schema[secondName]);
    EXPECT_FALSE(schema[responseName]);
    EXPECT_EQ(second->getBody().getAs<FieldAccessLogicalFunction>()->getField(), preservedFirst);
}

TEST(HttpCallLogicalOperatorTest, DynamicNamedInputsAreValidatedLogicallyAndConstructRuntimeOnlyOnLowering)
{
    const DataType millisType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};
    const auto input = child(
        Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("body"), text}, {Identifier::parse("url"), text}, {Identifier::parse("timeout"), millisType}});
    const auto op = HttpCallLogicalOperator::create(
        input,
        FieldAccessLogicalFunction{input.getOutputSchema()[Identifier::parse("body")].value()},
        FieldAccessLogicalFunction{input.getOutputSchema()[Identifier::parse("url")].value()},
        FieldAccessLogicalFunction{input.getOutputSchema()[Identifier::parse("timeout")].value()},
        {});
    EXPECT_EQ(op->getTimeoutMillis()->getDataType(), millisType);
    std::unordered_map<QualifiedIdentifierBase<1>, AsyncInputAccessor> fields;
    fields.emplace(
        op->getBody().getAs<FieldAccessLogicalFunction>()->getField().getFullyQualifiedName(),
        AsyncInputAccessor{RuntimeValue{std::string{"body"}}});
    fields.emplace(
        op->getUrl().getAs<FieldAccessLogicalFunction>()->getField().getFullyQualifiedName(),
        AsyncInputAccessor{RuntimeValue{std::string{"http://localhost"}}});
    fields.emplace(
        op->getTimeoutMillis()->getAs<FieldAccessLogicalFunction>()->getField().getFullyQualifiedName(),
        AsyncInputAccessor{RuntimeValue{int64_t{100}}});
    AsyncLoweringContext context{std::move(fields)};
    const auto lowered = HttpCallLogicalOperator::lowerToAsync(*op, context);
    EXPECT_EQ(lowered.getType(), "HttpCall");
    EXPECT_EQ(context.getDependencies().size(), 0U);

    for (const auto& retriesType :
         {DataType{DataType::Type::FLOAT64, DataType::NULLABLE::NOT_NULLABLE},
          DataType{DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE}})
    {
        const auto invalidInput = child(Schema<UnqualifiedUnboundField, Ordered>{{Identifier::parse("retries"), retriesType}});
        const auto retries = FieldAccessLogicalFunction{invalidInput.getOutputSchema()[Identifier::parse("retries")].value()};
        EXPECT_THROW(
            static_cast<void>(HttpCallLogicalOperator::create(
                                  invalidInput,
                                  ConstantValueLogicalFunction{text, "body"},
                                  ConstantValueLogicalFunction{text, "http://localhost/"},
                                  {},
                                  retries)
                                  .withInferredSchema()),
            Exception);
    }
}

TEST(HttpCallLogicalOperatorTest, ReflectionRoundTripRetainsConcreteTypeAndNamedLogicalInputs)
{
    const DataType uint64{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};
    const auto op = HttpCallLogicalOperator::create(
        child(),
        ConstantValueLogicalFunction{text, "body"},
        ConstantValueLogicalFunction{text, "http://localhost/"},
        ConstantValueLogicalFunction{uint64, "30000"},
        ConstantValueLogicalFunction{uint64, "2"});
    const auto schema = Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("response"), text}};
    auto resolved = SinkConfigSchema::create(Identifier::parse("file"), Identifier::parse("CSV"))
                        .value()
                        .resolveConfigs(
                            Schema<LiteralConfigValue, Ordered>{
                                LiteralConfigValue{QualifiedIdentifier::parse("FILE_PATH"), "/dev/null"},
                                LiteralConfigValue{QualifiedIdentifier::parse("HOST"), "localhost"},
                                LiteralConfigValue{QualifiedIdentifier::parse("OUTPUT_FORMATTER.TYPE"), "CSV"}})
                        .value();
    auto [generalConfig, sinkSchema, pluginSinkConfig, outputFormatterDescriptor] = std::move(resolved);
    const auto descriptor = SinkDescriptor::createNamed(
        INVALID_SINK_ID,
        Identifier::parse("http_test_sink"),
        schema,
        std::move(generalConfig),
        std::move(pluginSinkConfig),
        std::move(outputFormatterDescriptor));
    const auto sinkOp = SinkLogicalOperator::create(LogicalOperator{op}, descriptor).withInferredSchema();
    const LogicalPlan plan{QueryId{1}, {LogicalOperator{sinkOp}}};
    const auto restored = QueryPlanSerializationUtil::deserializeQueryPlan(QueryPlanSerializationUtil::serializeQueryPlan(plan));
    const auto roots = restored.getRootOperators();
    ASSERT_EQ(roots.size(), 1U);
    const auto restoredSink = roots.front().getAs<SinkLogicalOperator>();
    const auto concrete = restoredSink->getChild().tryGetAs<HttpCallLogicalOperator>();
    ASSERT_TRUE(concrete.has_value());
    EXPECT_TRUE(StructuralFunctionEqual{}(concrete.value()->getBody(), op->getBody()));
    EXPECT_TRUE(StructuralFunctionEqual{}(concrete.value()->getUrl(), op->getUrl()));
    ASSERT_TRUE(concrete.value()->getTimeoutMillis().has_value());
    ASSERT_TRUE(concrete.value()->getRetries().has_value());
    EXPECT_TRUE(StructuralFunctionEqual{}(*concrete.value()->getTimeoutMillis(), *op->getTimeoutMillis()));
    EXPECT_TRUE(StructuralFunctionEqual{}(*concrete.value()->getRetries(), *op->getRetries()));
}
}
