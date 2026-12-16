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

#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <string>
#include <tuple>
#include <vector>

#include <Util/Reflection.hpp>
#include <Util/Reflection/BinaryStore.hpp>
#include <gtest/gtest.h>
#include <rfl/json/write.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <ModelAccess.hpp>

namespace NES
{
namespace
{

/// NOLINTBEGIN(readability-magic-numbers)
ImportedModel makeSyntheticImportedModel()
{
    constexpr std::array<std::byte, 5> graphBytes{std::byte{0x3C}, std::byte{0x00}, std::byte{0x80}, std::byte{0xFF}, std::byte{0x3E}};
    constexpr std::array<std::byte, 4> weightsBytes{std::byte{0xDE}, std::byte{0xAD}, std::byte{0x00}, std::byte{0xBE}};
    return detail::ModelAccess::makeImported(
        detail::OpenVinoModel{
            .modelGraph = detail::RefCountedByteBuffer::fromBytes(graphBytes),
            .modelWeights = detail::RefCountedByteBuffer::fromBytes(weightsBytes)},
        "forward",
        std::vector<size_t>{1, 3, 4},
        std::vector<size_t>{1, 2});
}

}

TEST(ModelSerializationTest, ImportedModelBlobStoreRoundTripPreservesSignatureAndBinaryPayload)
{
    const auto original = makeSyntheticImportedModel();
    const auto store = std::make_shared<BinaryStore>();

    const auto reflected = ReflectionContext{BlobWriter{.store = store}}.reflect(original);
    ASSERT_EQ(store->size(), 2U);
    EXPECT_TRUE(std::ranges::equal(store->read(0), original.getBackendModel().modelGraphView()));
    EXPECT_TRUE(std::ranges::equal(store->read(1), original.getBackendModel().modelWeightsView()));

    const auto reflectedJson = rfl::json::write(*reflected);
    EXPECT_TRUE(reflectedJson.contains("\"graphBlobId\""));
    EXPECT_TRUE(reflectedJson.contains("\"weightsBlobId\""));
    EXPECT_FALSE(reflectedJson.contains("\"modelGraph\""));
    EXPECT_FALSE(reflectedJson.contains("\"modelWeights\""));

    const auto restored = ReflectionContext{BlobReader{.store = store}}.unreflect<ImportedModel>(reflected);
    EXPECT_EQ(restored, original);
    EXPECT_EQ(restored.getFunctionName(), "forward");
}

TEST(ModelSerializationTest, ImportedModelRejectsMismatchedBlobAndBase64Contexts)
{
    const auto original = makeSyntheticImportedModel();
    const auto store = std::make_shared<BinaryStore>();

    const auto blobReflected = ReflectionContext{BlobWriter{.store = store}}.reflect(original);
    ASSERT_EXCEPTION_ERRORCODE(std::ignore = ReflectionContext{}.unreflect<ImportedModel>(blobReflected), ErrorCode::CannotDeserialize);

    const auto base64Reflected = ReflectionContext{}.reflect(original);
    ASSERT_EXCEPTION_ERRORCODE(
        std::ignore = ReflectionContext{BlobReader{.store = store}}.unreflect<ImportedModel>(base64Reflected),
        ErrorCode::CannotDeserialize);
}

/// Copies of a model share their blobs, and the models read back share one payload.
TEST(ModelSerializationTest, CopiesOfAModelShareTheirBlobs)
{
    const auto original = makeSyntheticImportedModel();
    const auto copy = original;
    const auto store = std::make_shared<BinaryStore>();

    const ReflectionContext writeContext{BlobWriter{.store = store}};
    const auto reflectedOriginal = writeContext.reflect(original);
    const auto reflectedCopy = writeContext.reflect(copy);
    EXPECT_EQ(store->size(), 2U) << "graph and weights once";

    const ReflectionContext readContext{BlobReader{.store = store}};
    const auto restoredOriginal = readContext.unreflect<ImportedModel>(reflectedOriginal);
    const auto restoredCopy = readContext.unreflect<ImportedModel>(reflectedCopy);
    EXPECT_EQ(restoredOriginal, original);
    EXPECT_EQ(restoredOriginal.getBackendModel().modelGraph.buffer, restoredCopy.getBackendModel().modelGraph.buffer);
    EXPECT_EQ(restoredOriginal.getBackendModel().modelWeights.buffer, restoredCopy.getBackendModel().modelWeights.buffer);
}

/// NOLINTEND(readability-magic-numbers)

}
