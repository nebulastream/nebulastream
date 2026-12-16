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
#include <ranges>
#include <span>
#include <string>
#include <tuple>
#include <vector>

#include <Util/Reflection.hpp>
#include <Util/Reflection/BinaryStore.hpp>
#include <gtest/gtest.h>
#include <rfl/Generic.hpp>
#include <rfl/json/read.hpp>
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
    const auto writeStore = std::make_shared<BinaryStore>();

    const auto reflected = ReflectionContext{std::static_pointer_cast<BlobWriter>(writeStore)}.reflect(original);
    ASSERT_EQ(writeStore->size(), 2U);
    EXPECT_TRUE(std::ranges::equal(writeStore->read(0), original.getBackendModel().modelGraphView()));
    EXPECT_TRUE(std::ranges::equal(writeStore->read(1), original.getBackendModel().modelWeightsView()));

    const auto reflectedJson = rfl::json::write(*reflected);
    EXPECT_TRUE(reflectedJson.contains("\"graphBlobId\""));
    EXPECT_TRUE(reflectedJson.contains("\"weightsBlobId\""));
    EXPECT_FALSE(reflectedJson.contains("\"modelGraph\""));
    EXPECT_FALSE(reflectedJson.contains("\"modelWeights\""));

    const auto blobSpans
        = writeStore->entries() | std::views::transform([](const auto& entry) { return entry.view(); }) | std::ranges::to<std::vector>();
    const auto readStore = std::make_shared<BinaryStore>(blobSpans);

    const auto restored = ReflectionContext{std::static_pointer_cast<BlobReader>(readStore)}.unreflect<ImportedModel>(reflected);
    EXPECT_EQ(restored, original);
    EXPECT_EQ(restored.getFunctionName(), "forward");
}

TEST(ModelSerializationTest, ImportedModelBlobStoreRoundTripPreservesEmptyByteArrays)
{
    const auto emptyModel = detail::ModelAccess::makeImported(
        detail::OpenVinoModel{
            .modelGraph = detail::RefCountedByteBuffer{},
            .modelWeights = detail::RefCountedByteBuffer::fromBytes(std::span<const std::byte>{})},
        "empty_identity",
        std::vector<size_t>{1, 4},
        std::vector<size_t>{1, 4});

    const auto writeStore = std::make_shared<BinaryStore>();
    const auto reflected = ReflectionContext{std::static_pointer_cast<BlobWriter>(writeStore)}.reflect(emptyModel);
    ASSERT_EQ(writeStore->size(), 2U);
    EXPECT_TRUE(writeStore->read(0).empty());
    EXPECT_TRUE(writeStore->read(1).empty());

    const auto parsed = rfl::json::read<rfl::Generic>(rfl::json::write(*reflected));
    ASSERT_TRUE(parsed.has_value());

    const auto blobSpans
        = writeStore->entries() | std::views::transform([](const auto& entry) { return entry.view(); }) | std::ranges::to<std::vector>();
    const auto readStore = std::make_shared<BinaryStore>(blobSpans);

    const auto restored = ReflectionContext{std::static_pointer_cast<BlobReader>(readStore)}.unreflect<ImportedModel>(Reflected{*parsed});
    EXPECT_EQ(restored, emptyModel);
    EXPECT_TRUE(restored.empty());
    EXPECT_TRUE(restored.getBackendModel().modelGraphView().empty());
    EXPECT_TRUE(restored.getBackendModel().modelWeightsView().empty());
}

TEST(ModelSerializationTest, ImportedModelVariantUnreflectionFollowsPayloadNotContext)
{
    const auto original = makeSyntheticImportedModel();
    const auto writeStore = std::make_shared<BinaryStore>();

    const auto blobReflected = ReflectionContext{std::static_pointer_cast<BlobWriter>(writeStore)}.reflect(original);
    ASSERT_EXCEPTION_ERRORCODE(std::ignore = ReflectionContext{}.unreflect<ImportedModel>(blobReflected), ErrorCode::CannotDeserialize);
    ASSERT_EXCEPTION_ERRORCODE(
        std::ignore = ReflectionContext{std::shared_ptr<BlobReader>{nullptr}}.unreflect<ImportedModel>(blobReflected),
        ErrorCode::CannotDeserialize);

    /// A base64-encoded variant unreflects from its inline payload even when a BlobReader is present in the context.
    const auto base64Reflected = ReflectionContext{}.reflect(original);
    const auto emptyStore = std::make_shared<BinaryStore>();
    const auto restoredFromBase64
        = ReflectionContext{std::static_pointer_cast<BlobReader>(emptyStore)}.unreflect<ImportedModel>(base64Reflected);
    EXPECT_EQ(restoredFromBase64, original);
}

/// Copies of a model share their blobs, and the models read back share one payload.
TEST(ModelSerializationTest, CopiesOfAModelShareTheirBlobs)
{
    const auto original = makeSyntheticImportedModel();
    const auto copy = original; /// NOLINT(performance-unnecessary-copy-initialization) - intentional copy for testing
    const auto store = std::make_shared<BinaryStore>();

    const ReflectionContext writeContext{std::static_pointer_cast<BlobWriter>(store)};
    const auto reflectedOriginal = writeContext.reflect(original);
    const auto reflectedCopy = writeContext.reflect(copy);
    EXPECT_EQ(store->size(), 2U) << "graph and weights once";

    const ReflectionContext readContext{std::static_pointer_cast<BlobReader>(store)};
    const auto restoredOriginal = readContext.unreflect<ImportedModel>(reflectedOriginal);
    const auto restoredCopy = readContext.unreflect<ImportedModel>(reflectedCopy);
    EXPECT_EQ(restoredOriginal, original);
    EXPECT_EQ(restoredOriginal.getBackendModel().modelGraph.buffer, restoredCopy.getBackendModel().modelGraph.buffer);
    EXPECT_EQ(restoredOriginal.getBackendModel().modelWeights.buffer, restoredCopy.getBackendModel().modelWeights.buffer);
}

/// NOLINTEND(readability-magic-numbers)

}
