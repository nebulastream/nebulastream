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
#include <filesystem>
#include <fstream>
#include <initializer_list>

#include <unistd.h>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <BaseUnitTest.hpp>

#include <ranges>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <ErrorHandling.hpp>

#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

#include <Model.hpp>

namespace NES
{


static DataType dt(DataType::Type type)
{
    return DataType{type, DataType::NULLABLE::NOT_NULLABLE};
}

/// Build an ordered field list with N auto-named fields of the given type.
static Schema<UnqualifiedUnboundField, Ordered> fields(size_t count, DataType::Type type)
{
    std::vector<UnqualifiedUnboundField> fieldVec;
    fieldVec.reserve(count);
    for (size_t i = 0; i < count; ++i)
    {
        fieldVec.emplace_back(Identifier::parse(fmt::format("f{}", i)), dt(type));
    }
    return std::move(fieldVec) | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
}

static Schema<UnqualifiedUnboundField, Ordered> singleField(std::string_view name, DataType type)
{
    return std::vector{UnqualifiedUnboundField{Identifier::parse(std::string{name}), std::move(type)}}
    | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
}

/// Returns a copy of `schema` with the first field replaced by one of the same name but `replacementType`.
/// Schema is immutable, so we rebuild from scratch.
static Schema<UnqualifiedUnboundField, Ordered>
replaceFirstFieldType(const Schema<UnqualifiedUnboundField, Ordered>& schema, DataType replacementType)
{
    auto fields = schema | std::ranges::to<std::vector>();
    fields.front() = UnqualifiedUnboundField{fields.front().getFullyQualifiedName(), std::move(replacementType)};
    return std::move(fields) | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
}

static std::filesystem::path identityPath()
{
    /// tiny_identity.onnx: f32, input shape [1,100], output shape [1,100] — 100 elements each side.
    return std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_identity.onnx";
}

static std::filesystem::path dynamicBatchPath()
{
    /// tiny_dynamic_batch.onnx: f32 identity with shape ["batch",100] on each side.
    return std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_dynamic_batch.onnx";
}

static std::filesystem::path fixedBatchPath()
{
    /// tiny_fixed_batch.onnx: f32 identity with shape [4,100] on each side.
    return std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_fixed_batch.onnx";
}

namespace
{
class ModelValidationTest : public ::testing::Test
{
};
}

/// NOLINTBEGIN(readability-magic-numbers)

TEST_F(ModelValidationTest, RegistersModelWithMatchingFloat32Schema)
{
    ASSERT_NO_THROW(
        RegisteredModel::create(
            "identity",
            identityPath(),
            ModelSchema{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)}));
}

TEST_F(ModelValidationTest, RegistersModelWithVarsizedSingleFieldOnBothSides)
{
    ASSERT_NO_THROW(
        RegisteredModel::create(
            "identity-varsized",
            identityPath(),
            ModelSchema{
                .inputs = singleField("blob_in", dt(DataType::Type::VARSIZED)),
                .outputs = singleField("blob_out", dt(DataType::Type::VARSIZED))}));
}

TEST_F(ModelValidationTest, RejectsNonFloat32NonVarsizedInputType)
{
    const auto ins = replaceFirstFieldType(fields(100, DataType::Type::FLOAT32), dt(DataType::Type::INT32));
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create("m", identityPath(), ModelSchema{.inputs = ins, .outputs = fields(100, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, RejectsNonFloat32NonVarsizedOutputType)
{
    const auto outs = replaceFirstFieldType(fields(100, DataType::Type::FLOAT32), dt(DataType::Type::INT64));
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create("m", identityPath(), ModelSchema{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = outs}),
        NES::ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, RejectsVarsizedMixedWithSiblings)
{
    const auto mixedInputs
        = std::
              vector{UnqualifiedUnboundField{Identifier::parse("blob"), dt(DataType::Type::VARSIZED)}, UnqualifiedUnboundField{Identifier::parse("tail"), dt(DataType::Type::FLOAT32)}}
        | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create("m", identityPath(), ModelSchema{.inputs = mixedInputs, .outputs = fields(100, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, RejectsInputFieldCountMismatch)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "m",
            identityPath(),
            /// model expects 100 elements
            ModelSchema{.inputs = fields(99, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, RejectsOutputFieldCountMismatch)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "m",
            identityPath(),
            /// model produces 100 elements
            ModelSchema{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(10, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

/// A dynamic batch dimension resolves to 1, so the model registers against a schema
/// describing a single sample.
TEST_F(ModelValidationTest, RegistersModelWithDynamicBatchDimension)
{
    ASSERT_NO_THROW(
        RegisteredModel::create(
            "m",
            dynamicBatchPath(),
            ModelSchema{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)}));
}

/// The declared schema is still validated against the resolved shape: a schema written
/// for a batch of 4 no longer matches once the dynamic dimension has become 1.
TEST_F(ModelValidationTest, RejectsSchemaThatDoesNotMatchResolvedBatchDimension)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "m",
            dynamicBatchPath(),
            ModelSchema{.inputs = fields(400, DataType::Type::FLOAT32), .outputs = fields(400, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

/// A model wanting several samples per invocation cannot be driven one tuple at a time.
TEST_F(ModelValidationTest, RejectsModelWithFixedBatchDimension)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "m",
            fixedBatchPath(),
            ModelSchema{.inputs = fields(400, DataType::Type::FLOAT32), .outputs = fields(400, DataType::Type::FLOAT32)}),
        NES::ErrorCode::CannotLoadModel);
}

static std::filesystem::path multiTypedPath()
{
    /// tiny_multi_typed.onnx: inputs input_ids, attention_mask (i64 [batch, seq]); outputs masked_sum (f32 [batch, 1]),
    /// shifted_ids (i64 [batch, seq]).
    return std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_multi_typed.onnx";
}

static Schema<UnqualifiedUnboundField, Ordered> varsizedFields(const std::vector<std::string>& names)
{
    return names
        | std::views::transform([](const std::string& name)
                                { return UnqualifiedUnboundField{Identifier::parse(name), dt(DataType::Type::VARSIZED)}; })
        | std::ranges::to<Schema<UnqualifiedUnboundField, Ordered>>();
}

TEST_F(ModelValidationTest, RegistersOneVarsizedFieldPerTensor)
{
    ASSERT_NO_THROW(
        RegisteredModel::create(
            "multi",
            multiTypedPath(),
            ModelSchema{
                .inputs = varsizedFields({"input_ids", "attention_mask"}), .outputs = varsizedFields({"masked_sum", "shifted_ids"})}));
}

TEST_F(ModelValidationTest, RejectsVarsizedFieldCountOtherThanTensorCount)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "multi",
            multiTypedPath(),
            ModelSchema{.inputs = varsizedFields({"input_ids"}), .outputs = varsizedFields({"masked_sum", "shifted_ids"})}),
        ErrorCode::CannotLoadModel);
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "multi",
            multiTypedPath(),
            ModelSchema{.inputs = varsizedFields({"input_ids", "attention_mask"}), .outputs = varsizedFields({"masked_sum"})}),
        ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, RejectsFloat32FieldsForNonFloat32OrSeveralTensors)
{
    ASSERT_EXCEPTION_ERRORCODE(
        RegisteredModel::create(
            "multi",
            multiTypedPath(),
            ModelSchema{.inputs = fields(2, DataType::Type::FLOAT32), .outputs = varsizedFields({"masked_sum", "shifted_ids"})}),
        ErrorCode::CannotLoadModel);
}

TEST_F(ModelValidationTest, ChecksModelsOnTheGpu)
{
    const auto engine = std::filesystem::temp_directory_path() / fmt::format("nes-model-validation-test-{}.plan", ::getpid());
    std::ofstream(engine) << "engine";
    const ModelSchema varSized{
        .inputs = singleField("blob_in", dt(DataType::Type::VARSIZED)), .outputs = singleField("blob_out", dt(DataType::Type::VARSIZED))};
    const ModelSchema floats{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)};
    const ModelExecution gpu{.device = "GPU", .concurrentCalls = 1, .precision = "FP32", .shapes = ""};
    auto withShapes = gpu;
    withShapes.shapes = "blob:1,2,3";

    /// The input of the model has a fixed shape and needs no range. An engine is only read when a query starts.
    EXPECT_EQ(RegisteredModel::create("identity", identityPath(), varSized, gpu).getExecution(), gpu);
    EXPECT_NO_THROW(RegisteredModel::create("engine", engine, varSized, gpu));

    EXPECT_THROW(RegisteredModel::create("float-fields", identityPath(), floats, gpu), Exception);
    EXPECT_THROW(RegisteredModel::create("unknown-input", identityPath(), varSized, withShapes), Exception);
    EXPECT_THROW(RegisteredModel::create("engine-with-shapes", engine, varSized, withShapes), Exception);
    EXPECT_THROW(RegisteredModel::create("engine-on-cpu", engine, varSized), Exception);
    EXPECT_THROW(
        RegisteredModel::create("saved-model", std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_savedmodel", varSized, gpu), Exception);
    std::filesystem::remove(engine);
}

TEST_F(ModelValidationTest, ChecksModelsOnTheTpu)
{
    const auto module = std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_add.mlir";
    const auto varSized = [](std::initializer_list<std::string_view> names)
    {
        std::vector<UnqualifiedUnboundField> fields;
        for (const auto name : names)
        {
            fields.emplace_back(Identifier::parse(std::string{name}), dt(DataType::Type::VARSIZED));
        }
        return Schema<UnqualifiedUnboundField, Ordered>{std::move(fields)};
    };
    const ModelExecution tpu{.device = "TPU", .concurrentCalls = 2, .precision = "FP32", .shapes = ""};

    /// tiny_add.mlir: @main(f32[1,4], f32[1,4]) -> (f32[1,4], f32[1])
    const auto model = RegisteredModel::create(
        "add", module, ModelSchema{.inputs = varSized({"lhs", "rhs"}), .outputs = varSized({"sum", "total"})}, tpu);
    EXPECT_EQ(model.getExecution(), tpu);
    ASSERT_EQ(model.getImported().getInputs().size(), 2);
    EXPECT_EQ(model.getImported().getInputs()[0], (TensorSpec{.name = "arg0", .type = TensorElementType::F32, .shape = {1, 4}}));
    EXPECT_EQ(model.getImported().getOutputs()[1], (TensorSpec{.name = "result1", .type = TensorElementType::F32, .shape = {1}}));

    EXPECT_THROW(
        RegisteredModel::create("one-input", module, ModelSchema{.inputs = varSized({"lhs"}), .outputs = varSized({"sum", "total"})}, tpu),
        Exception);
    EXPECT_THROW(
        RegisteredModel::create(
            "floats", module, ModelSchema{.inputs = fields(4, DataType::Type::FLOAT32), .outputs = varSized({"sum", "total"})}, tpu),
        Exception);
    EXPECT_THROW(
        RegisteredModel::create(
            "onnx", identityPath(), ModelSchema{.inputs = varSized({"blob_in"}), .outputs = varSized({"blob_out"})}, tpu),
        Exception);
}

TEST_F(ModelValidationTest, ParsesShapeRanges)
{
    /// The name of a tensor can contain colons.
    const auto ranges = parseShapeRanges("boxes:1x1x4,1x22x4,1x128x4;model/grid:0:3,25,35");
    ASSERT_TRUE(ranges.has_value()) << ranges.error();
    EXPECT_EQ(
        *ranges,
        (std::vector{
            ShapeRange{.tensor = "boxes", .smallest = {1, 1, 4}, .typical = {1, 22, 4}, .largest = {1, 128, 4}},
            ShapeRange{.tensor = "model/grid:0", .smallest = {3}, .typical = {25}, .largest = {35}}}));
}

TEST_F(ModelValidationTest, RejectsInvalidShapeRanges)
{
    for (const auto* text :
         {"",
          "boxes",
          ":1,2,3",
          "boxes:1x4,2x4",
          "boxes:1x4,2x4,3x4,4x4",
          "boxes:1x4,2x4,x",
          "boxes:0x4,2x4,3x4",
          "boxes:3x4,2x4,4x4",
          "boxes:4,2x4,3x4",
          "boxes:1,2,3;boxes:1,2,3"})
    {
        EXPECT_FALSE(parseShapeRanges(text).has_value()) << text;
    }
}

/// NOLINTEND(readability-magic-numbers)

}
