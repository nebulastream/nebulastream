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

#include <gtest/gtest.h>

#include <BaseUnitTest.hpp>

#include <atomic>
#include <cstddef>
#include <filesystem>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>
#include <rfl/json/read.hpp>
#include <rfl/json/write.hpp>

#include <Configurations/ConfigLiteral.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/LogicalFunctionProvider.hpp>
#include <Functions/ModelLogicalFunction.hpp>
#include <Functions/OperatorAsScalarLogicalFunction.hpp> /// NOLINT(misc-include-cleaner) Used inside #ifdef INFERENCE_TEST_DATA.
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/InferModelNameLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Serialization/LogicalOperatorReflection.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>
#include <Util/Reflection/SharedPointerSerializationState.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>

#ifdef INFERENCE_TEST_DATA
namespace NES
{


/// Build and validate a fresh RegisteredModel. Names are made unique by a monotonic
/// counter so distinct tests never collide on model identity.
static RegisteredModel loadModel(
    std::string_view onnxFile,
    const Schema<UnqualifiedUnboundField, Ordered>& inputs,
    const Schema<UnqualifiedUnboundField, Ordered>& outputs)
{
    static std::atomic<size_t> counter{0};
    const auto name = fmt::format("m_{}", counter.fetch_add(1));

    return RegisteredModel::create(
        name, std::filesystem::path(INFERENCE_TEST_DATA) / std::string(onnxFile), ModelSchema{.inputs = inputs, .outputs = outputs});
}

/// Default 1-input/1-output FLOAT32 model: takes `in_0`, produces `prediction`.
static RegisteredModel defaultModel()
{
    return loadModel(
        "tiny_1_to_1.onnx",
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32}},
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("prediction"), DataType::Type::FLOAT32}});
}

/// NOLINTBEGIN(readability-magic-numbers, bugprone-unchecked-optional-access)
/// Build a SourceDescriptorLogicalOperator with the given field schema; used as the InferModel
/// child in schema-inference tests so the resulting Field-typed schema is fully bound to a
/// real producing operator.
static TypedLogicalOperator<SourceDescriptorLogicalOperator>
makeSourceWithSchema(std::string_view sourceName, const Schema<UnqualifiedUnboundField, Ordered>& schema)
{
    const auto logical = LogicalSource{Identifier::parse(std::string{sourceName}), schema};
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

class InferModelLogicalOperatorTest : public ::testing::Test
{
};

/// Construction and basic accessors on InferModelLogicalOperator (no child set).
TEST_F(InferModelLogicalOperatorTest, BasicProperties)
{
    const auto op = TypedLogicalOperator<InferModelLogicalOperator>{defaultModel()};

    EXPECT_NO_THROW({
        const LogicalOperator wrapped{op};
        (void)wrapped;
    });
    EXPECT_EQ(op->getName(), "InferModel");
    EXPECT_TRUE(op->getChildren().empty());

    const auto description = op->explain(ExplainVerbosity::Short, OperatorId{1});
    EXPECT_FALSE(description.empty());
    EXPECT_NE(description.find("INFER_MODEL"), std::string::npos);

    const auto debugDesc = op->explain(ExplainVerbosity::Debug, OperatorId{42});
    EXPECT_NE(debugDesc.find("42"), std::string::npos);

    EXPECT_EQ(op->getModel().getSchema().inputs.size(), 1U);
    EXPECT_EQ(op->getModel().getSchema().outputs.size(), 1U);
}

/// Happy path: model input field is present in the child's schema; output is child fields ∪ model outputs.
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceHappyPath)
{
    auto source = makeSourceWithSchema(
        "src",
        Schema<UnqualifiedUnboundField, Ordered>{
            UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32},
            UnqualifiedUnboundField{Identifier::parse("sibling"), DataType::Type::UINT64}});

    const auto op = TypedLogicalOperator<InferModelLogicalOperator>{defaultModel(), LogicalOperator{source}};

    /// Output = child fields (in_0, sibling) ∪ model outputs (prediction) — 3 fields total.
    const auto outputSchema = op->getOutputSchema();
    EXPECT_EQ(outputSchema.size(), 3U);
    EXPECT_TRUE(outputSchema[Identifier::parse("in_0")].has_value());
    EXPECT_TRUE(outputSchema[Identifier::parse("sibling")].has_value());
    EXPECT_TRUE(outputSchema[Identifier::parse("prediction")].has_value());

    const auto predictionField = outputSchema[Identifier::parse("prediction")];
    ASSERT_TRUE(predictionField.has_value());
    EXPECT_EQ(predictionField->getDataType().type, DataType::Type::FLOAT32);
    EXPECT_FALSE(predictionField->getDataType().nullable);
}

/// Model input field missing in child's schema throws CannotInferSchema.
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceMissingField)
{
    auto source = makeSourceWithSchema(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("other"), DataType::Type::FLOAT32}});

    ASSERT_EXCEPTION_ERRORCODE(
        (TypedLogicalOperator<InferModelLogicalOperator>{defaultModel(), LogicalOperator{source}}), NES::ErrorCode::CannotInferSchema);
}

/// Model input field present but with the wrong type throws CannotInferSchema.
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceTypeMismatch)
{
    auto source = makeSourceWithSchema(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::INT32}});

    ASSERT_EXCEPTION_ERRORCODE(
        (TypedLogicalOperator<InferModelLogicalOperator>{defaultModel(), LogicalOperator{source}}), NES::ErrorCode::CannotInferSchema);
}

/// Nullable model input field is rejected; model inputs must be non-nullable.
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceRejectsNullableInput)
{
    auto source = makeSourceWithSchema(
        "src",
        Schema<UnqualifiedUnboundField, Ordered>{
            UnqualifiedUnboundField{Identifier::parse("in_0"), DataType{DataType::Type::FLOAT32, DataType::NULLABLE::IS_NULLABLE}}});

    ASSERT_EXCEPTION_ERRORCODE(
        (TypedLogicalOperator<InferModelLogicalOperator>{defaultModel(), LogicalOperator{source}}), NES::ErrorCode::CannotInferSchema);
}

/// A model output that shadows an upstream field name is a collision; surfaced as CannotInferSchema
/// (consistent with the join operator's behavior — output schema is the strict union).
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceRejectsNameCollision)
{
    auto source = makeSourceWithSchema(
        "src",
        Schema<UnqualifiedUnboundField, Ordered>{
            UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32},
            UnqualifiedUnboundField{Identifier::parse("prediction"), DataType::Type::FLOAT32}});

    ASSERT_EXCEPTION_ERRORCODE(
        (TypedLogicalOperator<InferModelLogicalOperator>{defaultModel(), LogicalOperator{source}}), NES::ErrorCode::CannotInferSchema);
}

/// VARSIZED model input passes through fine when the child supplies a matching VARSIZED field.
TEST_F(InferModelLogicalOperatorTest, SchemaInferenceVarsizedInputAccepted)
{
    const auto model = loadModel(
        "tiny_1_to_1.onnx",
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("text"), DataType::Type::VARSIZED}},
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("embedding"), DataType::Type::FLOAT32}});

    auto source = makeSourceWithSchema(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("text"), DataType::Type::VARSIZED}});

    const auto op = TypedLogicalOperator<InferModelLogicalOperator>{model, LogicalOperator{source}};
    const auto outputSchema = op->getOutputSchema();
    EXPECT_EQ(outputSchema.size(), 2U);
    EXPECT_TRUE(outputSchema[Identifier::parse("text")].has_value());
    EXPECT_TRUE(outputSchema[Identifier::parse("embedding")].has_value());
}

/// InferModelNameLogicalOperator construction, getName, explain.
TEST_F(InferModelLogicalOperatorTest, NameVariantBasicProperties)
{
    const auto nameOp = TypedLogicalOperator<InferModelNameLogicalOperator>{std::string{"myModel"}};

    EXPECT_EQ(std::string{nameOp->getName()}, "InferModelName");
    EXPECT_EQ(nameOp->getModelName(), "myModel");
    EXPECT_TRUE(nameOp->getChildren().empty());

    const auto desc = nameOp->explain(ExplainVerbosity::Short, OperatorId{2});
    EXPECT_FALSE(desc.empty());
    EXPECT_NE(desc.find("myModel"), std::string::npos);

    EXPECT_NO_THROW({
        const LogicalOperator wrapped{nameOp};
        (void)wrapped;
    });
}

TEST_F(InferModelLogicalOperatorTest, ExplicitInputArgumentsAndReflectionRoundTrip)
{
    auto source = makeSourceWithSchema(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("raw_val"), DataType::Type::FLOAT32}});
    const LogicalFunction expr = AddLogicalFunction{
        UnboundFieldAccessLogicalFunction{Identifier::parse("raw_val")},
        ConstantValueLogicalFunction{DataType{DataType::Type::FLOAT32, DataType::NULLABLE::NOT_NULLABLE}, "2.0"}};

    const auto singleOutputModel = defaultModel();
    const auto op = InferModelLogicalOperator::create(LogicalOperator{source}, singleOutputModel, {expr});
    ASSERT_EQ(op->getInputArguments().size(), 1U);
    EXPECT_TRUE(op->getInputArguments().front().tryGetAs<AddLogicalFunction>().has_value());
    EXPECT_TRUE(op->getOutputSchema().contains(Identifier::parse("raw_val")));
    EXPECT_TRUE(op->getOutputSchema().contains(Identifier::parse("prediction")));

    const auto writerState = std::make_shared<SharedPointerSerializationState>();
    const auto reflected = ReflectionContext{writerState}.reflect(std::pair{LogicalOperator{op}, LogicalOperator{op}});
    const ReflectionContext reader{std::make_shared<SharedPointerDeserializationState>(*writerState)};
    const auto [restoredFirst, restoredSecond] = reader.unreflect<std::pair<LogicalOperator, LogicalOperator>>(reflected);
    EXPECT_EQ(restoredFirst, restoredSecond);
    const auto restoredInfer = restoredFirst.getAs<InferModelLogicalOperator>();
    EXPECT_EQ(restoredInfer->getModel(), op->getModel());
    ASSERT_EQ(restoredInfer->getInputArguments().size(), 1U);
    EXPECT_TRUE(restoredInfer->getInputArguments().front().tryGetAs<AddLogicalFunction>().has_value());
    EXPECT_EQ(*restoredInfer, *InferModelLogicalOperator::create(LogicalOperator{source}, singleOutputModel, {expr}));
    const auto rawField = source->getOutputSchema()[Identifier::parse("raw_val")].value();
    EXPECT_NE(
        *restoredInfer,
        *InferModelLogicalOperator::create(LogicalOperator{source}, singleOutputModel, {FieldAccessLogicalFunction{rawField}}));
}

TEST_F(InferModelLogicalOperatorTest, ScalarFunctionSyntaxInfersOutputNameAndRejectsMultiOutputModels)
{
    auto source = makeSourceWithSchema(
        "src", Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("x"), DataType::Type::FLOAT32}});
    const auto model = defaultModel();

    const auto unresolvedCall = LogicalFunctionProvider::provide(
        "INFER_MODEL",
        {UnboundFieldAccessLogicalFunction{Identifier::parse("my_model")}, UnboundFieldAccessLogicalFunction{Identifier::parse("x")}});
    EXPECT_FALSE(unresolvedCall.getAs<OperatorAsScalarLogicalFunction>()->tryGetOutputName().has_value());

    const auto resolvedCall = LogicalFunctionProvider::provide(
        "INFER_MODEL", {ModelLogicalFunction{model}, UnboundFieldAccessLogicalFunction{Identifier::parse("x")}});
    ASSERT_EQ(resolvedCall.getAs<OperatorAsScalarLogicalFunction>()->tryGetOutputName(), Identifier::parse("prediction"));

    const auto typedCall = TypeInferenceContext{source->getOutputSchema()}.inferType(resolvedCall);
    EXPECT_EQ(typedCall.getDataType(), DataType(DataType::Type::FLOAT32, DataType::NULLABLE::NOT_NULLABLE));
    const auto loweredOp = typedCall.getAs<OperatorAsScalarLogicalFunction>()->toLogicalOperator(LogicalOperator{source});
    EXPECT_TRUE(loweredOp.tryGetAs<InferModelLogicalOperator>().has_value());
    EXPECT_TRUE(loweredOp.getOutputSchema().contains(Identifier::parse("prediction")));

    const auto multiOutModel = loadModel(
        "tiny_1_to_2.onnx",
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("in_0"), DataType::Type::FLOAT32}},
        Schema<UnqualifiedUnboundField, Ordered>{
            UnqualifiedUnboundField{Identifier::parse("out_0"), DataType::Type::FLOAT32},
            UnqualifiedUnboundField{Identifier::parse("out_1"), DataType::Type::FLOAT32}});
    const auto invalidCall = LogicalFunctionProvider::provide(
        "INFER_MODEL", {ModelLogicalFunction{multiOutModel}, UnboundFieldAccessLogicalFunction{Identifier::parse("x")}});
    EXPECT_FALSE(invalidCall.getAs<OperatorAsScalarLogicalFunction>()->tryGetOutputName().has_value());
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(TypeInferenceContext{source->getOutputSchema()}.inferType(invalidCall)), NES::ErrorCode::InvalidQuerySyntax);
}

/// NOLINTEND(readability-magic-numbers, bugprone-unchecked-optional-access)

}
#endif
