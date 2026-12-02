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

#include <ModelCatalog.hpp>

#include <cstddef>
#include <filesystem>
#include <fstream>

#include <unistd.h>

#include <fmt/format.h>
#include <gtest/gtest.h>

#include <ranges>
#include <string_view>
#include <utility>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>

#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

#include <ErrorHandling.hpp>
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

static std::filesystem::path identityPath()
{
    /// tiny_identity.onnx: f32, input shape [1,100], output shape [1,100] — 100 elements each side.
    return std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_identity.onnx";
}

class ModelCatalogTest : public ::testing::Test
{
};

/// NOLINTBEGIN(readability-magic-numbers)

TEST_F(ModelCatalogTest, RegistersModelWithMatchingFloat32Schema)
{
    ModelCatalog catalog;
    ASSERT_NO_THROW(catalog.registerModel(
        "identity",
        identityPath(),
        ModelSchema{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)}));
    EXPECT_TRUE(catalog.hasModel("identity"));
}

TEST_F(ModelCatalogTest, RegistersModelWithVarsizedSingleFieldOnBothSides)
{
    ModelCatalog catalog;
    ASSERT_NO_THROW(catalog.registerModel(
        "identity-varsized",
        identityPath(),
        ModelSchema{
            .inputs = singleField("blob_in", dt(DataType::Type::VARSIZED)),
            .outputs = singleField("blob_out", dt(DataType::Type::VARSIZED))}));
    EXPECT_TRUE(catalog.hasModel("identity-varsized"));
}

TEST_F(ModelCatalogTest, ParsesShapeRanges)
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

TEST_F(ModelCatalogTest, RejectsInvalidShapeRanges)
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

TEST_F(ModelCatalogTest, ChecksModelsOnTheGpu)
{
    const auto engine = std::filesystem::temp_directory_path() / fmt::format("nes-model-catalog-test-{}.plan", ::getpid());
    std::ofstream(engine) << "engine";
    const ModelSchema varSized{
        .inputs = singleField("blob_in", dt(DataType::Type::VARSIZED)), .outputs = singleField("blob_out", dt(DataType::Type::VARSIZED))};
    const ModelSchema floats{.inputs = fields(100, DataType::Type::FLOAT32), .outputs = fields(100, DataType::Type::FLOAT32)};
    const ModelExecution gpu{.device = "GPU", .threads = 1, .precision = "FP32", .shapes = ""};
    auto withShapes = gpu;
    withShapes.shapes = "blob:1,2,3";

    /// The input of the model has a fixed shape and needs no range. An engine is only read when a query starts.
    ModelCatalog catalog;
    EXPECT_NO_THROW(catalog.registerModel("identity", identityPath(), varSized, gpu));
    EXPECT_EQ(catalog.load("identity").getExecution(), gpu);
    EXPECT_NO_THROW(catalog.registerModel("engine", engine, varSized, gpu));

    EXPECT_THROW(catalog.registerModel("float-fields", identityPath(), floats, gpu), Exception);
    EXPECT_THROW(catalog.registerModel("unknown-input", identityPath(), varSized, withShapes), Exception);
    EXPECT_THROW(catalog.registerModel("engine-with-shapes", engine, varSized, withShapes), Exception);
    EXPECT_THROW(catalog.registerModel("engine-on-cpu", engine, varSized), Exception);
    EXPECT_THROW(
        catalog.registerModel("saved-model", std::filesystem::path(INFERENCE_TEST_DATA) / "tiny_savedmodel", varSized, gpu), Exception);
    std::filesystem::remove(engine);
}

/// NOLINTEND(readability-magic-numbers)

}
