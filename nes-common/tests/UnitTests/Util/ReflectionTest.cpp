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
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include <Util/Reflection.hpp>
#include <Util/Reflection/BinaryStore.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{

/// Inner type that uses context to determine deserialization behavior
struct InnerData
{
    std::string value;
    std::optional<int> optionalField;
};

/// Outer type that contains InnerData
struct OuterData
{
    std::string name;
    InnerData inner;
    int count;
};

namespace detail
{
/// We need the helper struct here even though the InnerData struct is reflectable,
/// so that we can overwrite the Unreflector for the InnerData without causing endless recursion
struct ReflectedInnerData
{
    std::string value;
    std::optional<int> optionalField;
};

}

/// Configuration struct to pass through context
struct InnerDataDeserializationConfig
{
    bool includeOptionalField;
};

template <>
struct Reflector<InnerData>
{
    Reflected operator()(const InnerData& data, const ReflectionContext& context) const
    {
        return context.reflect(detail::ReflectedInnerData{.value = data.value, .optionalField = data.optionalField});
    }
};

template <>
struct Unreflector<InnerData>
{
    using ContextType = InnerDataDeserializationConfig;

    ContextType config;

    explicit Unreflector(ContextType config) : config(std::move(config)) { }

    InnerData operator()(const Reflected& reflected, const ReflectionContext& context) const
    {
        auto [value, optionalField] = context.unreflect<detail::ReflectedInnerData>(reflected);

        InnerData result;
        result.value = value;

        /// Use context config to determine whether to include the optional field
        if (config.includeOptionalField)
        {
            result.optionalField = optionalField;
        }
        else
        {
            result.optionalField = std::nullopt;
        }

        return result;
    }
};

///NOLINTBEGIN(bugprone-unchecked-optional-access, readability-magic-numbers)
TEST(ReflectionTest, NestedContextPropagation)
{
    const OuterData outer{.name = "outer", .inner = InnerData{.value = "inner", .optionalField = 99}, .count = 5};

    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};

    auto reflected = context.reflect(outer);

    auto deserialized = context.unreflect<OuterData>(reflected);

    EXPECT_EQ(deserialized.name, "outer");
    EXPECT_EQ(deserialized.inner.value, "inner");
    EXPECT_TRUE(deserialized.inner.optionalField.has_value());
    EXPECT_EQ(deserialized.inner.optionalField.value(), 99);
    EXPECT_EQ(deserialized.count, 5);
}

TEST(ReflectionTest, NestedContextPropagationExcludesOptionalField)
{
    const OuterData outer{.name = "outer", .inner = InnerData{.value = "inner", .optionalField = 99}, .count = 5};

    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = false}};

    auto reflected = context.reflect(outer);

    auto deserialized = context.unreflect<OuterData>(reflected);

    EXPECT_EQ(deserialized.name, "outer");
    EXPECT_EQ(deserialized.inner.value, "inner");
    EXPECT_FALSE(deserialized.inner.optionalField.has_value());
    EXPECT_EQ(deserialized.count, 5);
}

TEST(ReflectionTest, VectorSerialization)
{
    const std::vector<InnerData> vec{
        InnerData{.value = "first", .optionalField = 1},
        InnerData{.value = "second", .optionalField = 2},
        InnerData{.value = "third", .optionalField = std::nullopt}};

    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};

    auto reflected = context.reflect(vec);

    auto deserialized = context.unreflect<std::vector<InnerData>>(reflected);

    ASSERT_EQ(deserialized.size(), 3);
    EXPECT_EQ(deserialized.at(0).value, "first");
    EXPECT_EQ(deserialized.at(0).optionalField.value(), 1);
    EXPECT_EQ(deserialized.at(1).value, "second");
    EXPECT_EQ(deserialized.at(1).optionalField.value(), 2);
    EXPECT_EQ(deserialized.at(2).value, "third");
    EXPECT_FALSE(deserialized.at(2).optionalField.has_value());
}

TEST(ReflectionTest, OptionalSerialization)
{
    const std::optional<InnerData> opt = InnerData{.value = "test", .optionalField = 42};

    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};

    auto reflected = context.reflect(opt);

    auto deserialized = context.unreflect<std::optional<InnerData>>(reflected);

    ASSERT_TRUE(deserialized.has_value());
    EXPECT_EQ(deserialized->value, "test");
    EXPECT_EQ(deserialized->optionalField.value(), 42);
}

TEST(ReflectionTest, OptionalEmpty)
{
    const std::optional<InnerData> opt = std::nullopt;

    const auto context = ReflectionContext{InnerDataDeserializationConfig{.includeOptionalField = true}};

    auto reflected = context.reflect(opt);

    auto deserialized = context.unreflect<std::optional<InnerData>>(reflected);

    EXPECT_FALSE(deserialized.has_value());
}

TEST(ReflectionTest, VariantSerialization)
{
    const std::variant<InnerData, int> variant = InnerData{.value = "test", .optionalField = 42};
    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};
    auto reflected = context.reflect(variant);
    auto deserialized = context.unreflect<std::variant<InnerData, int>>(reflected);
    ASSERT_TRUE(std::holds_alternative<InnerData>(deserialized));
    EXPECT_EQ(std::get<InnerData>(deserialized).value, "test");
    EXPECT_EQ(std::get<InnerData>(deserialized).optionalField.value(), 42);
}

TEST(ReflectionTest, PairSerialization)
{
    const std::pair<InnerData, int> pair = std::pair{InnerData{.value = "test", .optionalField = 42}, 123};
    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};
    auto reflected = context.reflect(pair);
    auto deserialized = context.unreflect<std::pair<InnerData, int>>(reflected);
    EXPECT_EQ(std::get<0>(deserialized).value, "test");
    EXPECT_EQ(std::get<0>(deserialized).optionalField.value(), 42);
    EXPECT_EQ(std::get<1>(deserialized), 123);
}

TEST(ReflectionTest, MapSerialization)
{
    const std::unordered_map<std::string, InnerData> map
        = {{"first", InnerData{.value = "first", .optionalField = 1}},
           {"second", InnerData{.value = "second", .optionalField = 2}},
           {"third", InnerData{.value = "third", .optionalField = std::nullopt}}};
    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};
    auto reflected = context.reflect(map);
    auto deserialized = context.unreflect<std::unordered_map<std::string, InnerData>>(reflected);
    ASSERT_EQ(deserialized.size(), 3);
    EXPECT_EQ(deserialized.at("first").value, "first");
    EXPECT_EQ(deserialized.at("first").optionalField.value(), 1);
    EXPECT_EQ(deserialized.at("second").value, "second");
    EXPECT_EQ(deserialized.at("second").optionalField.value(), 2);
    EXPECT_EQ(deserialized.at("third").value, "third");
    EXPECT_FALSE(deserialized.at("third").optionalField.has_value());
}

TEST(ReflectionTest, EnumSerialization)
{
    enum class TestEnum : uint8_t
    {
        First,
        Second,
        Third
    };
    const TestEnum testEnum = TestEnum::Second;
    const ReflectionContext context{InnerDataDeserializationConfig{.includeOptionalField = true}};
    auto reflected = context.reflect(testEnum);
    auto deserialized = context.unreflect<TestEnum>(reflected);
    EXPECT_EQ(deserialized, TestEnum::Second);
}

TEST(ReflectionTest, MissingConfig)
{
    const OuterData outer{.name = "outer", .inner = InnerData{.value = "inner", .optionalField = 99}, .count = 5};

    const ReflectionContext context{};
    auto reflected = context.reflect(outer);

    EXPECT_ANY_THROW(context.unreflect<OuterData>(reflected));
}

TEST(ReflectionTest, UnsignedConversion)
{
    /// Reflectcpp only has signed int64_t as a backing type in its rfl::Generic variant.
    /// C++ guarantees that for any uint64_t u static_cast<uint64_t>(static_cast<int64_t>(u)) == u ,
    /// but this test makes sure that no code of reflectcpp or us breaks this.
    constexpr uint64_t unsignedInput = std::dynamic_extent - 1;
    const ReflectionContext context{};
    const auto reflected = context.reflect(unsignedInput);
    const auto deserialized = context.unreflect<uint64_t>(reflected);
    EXPECT_EQ(deserialized, unsignedInput);
}

TEST(ReflectionTest, Unsigned32BitAboveIntMax)
{
    /// Regression: reflectcpp's Generic reader routes any integral with sizeof(T) <= sizeof(int)
    /// through a 32-bit, int-range-checked path. Since reflect() stores every integral as int64_t,
    /// a uint32_t above INT_MAX (a valid int64_t but out of `int` range) used to fail to unreflect.
    constexpr uint32_t unsignedInput = 0xFFFFFFFFU;
    static_assert(unsignedInput > static_cast<uint32_t>(std::numeric_limits<int>::max()));
    const ReflectionContext context{};
    const auto reflected = context.reflect(unsignedInput);
    const auto deserialized = context.unreflect<uint32_t>(reflected);
    EXPECT_EQ(deserialized, unsignedInput);
}

TEST(ReflectionTest, VariantWithUnsigned32BitAboveIntMax)
{
    /// Mirrors SourceDescriptor's config type: a variant whose active alternative is a large uint32_t.
    using ConfigType = std::variant<int32_t, uint32_t, int64_t, uint64_t>;
    const ConfigType input = static_cast<uint32_t>(3000000000U);
    const ReflectionContext context{};
    const auto reflected = context.reflect(input);
    const auto deserialized = context.unreflect<ConfigType>(reflected);
    ASSERT_TRUE(std::holds_alternative<uint32_t>(deserialized));
    EXPECT_EQ(std::get<uint32_t>(deserialized), 3000000000U);
}

TEST(ReflectionTest, TryGetOptionalContext)
{
    const ReflectionContext emptyContext{};
    EXPECT_FALSE(emptyContext.tryGet<InnerDataDeserializationConfig>().has_value());

    const ReflectionContext populatedContext{InnerDataDeserializationConfig{.includeOptionalField = true}, 42};
    const auto config = populatedContext.tryGet<InnerDataDeserializationConfig>();
    ASSERT_TRUE(config.has_value());
    EXPECT_TRUE(config->includeOptionalField);

    const auto count = populatedContext.tryGet<int>();
    ASSERT_TRUE(count.has_value());
    EXPECT_EQ(*count, 42);

    EXPECT_FALSE(populatedContext.tryGet<std::string>().has_value());
}

TEST(ReflectionTest, BinaryStoreOperations)
{
    const auto store = std::make_shared<BinaryStore>();
    EXPECT_EQ(store->size(), 0U);
    EXPECT_FALSE(store->contains(0));
    EXPECT_TRUE(store->entries().empty());

    const BlobWriter writer{.store = store};
    const BlobReader reader{.store = store};

    constexpr std::array<std::byte, 4> binaryPayload{std::byte{0x00}, std::byte{0x7F}, std::byte{0x80}, std::byte{0xFF}};
    const auto firstId = writer.write(binaryPayload);
    const auto emptyId = writer.write(std::span<const std::byte>{});

    EXPECT_EQ(firstId, 0U);
    EXPECT_EQ(emptyId, 1U);
    EXPECT_EQ(store->size(), 2U);
    EXPECT_TRUE(store->contains(firstId));
    EXPECT_TRUE(store->contains(emptyId));
    EXPECT_FALSE(store->contains(2));
    EXPECT_TRUE(std::ranges::equal(reader.read(firstId), binaryPayload));
    EXPECT_TRUE(reader.read(emptyId).empty());

    /// Insert under a non-sequential id, then overwrite an existing id via insert_or_assign.
    const std::vector<std::byte> explicitPayload{std::byte{0xAB}, std::byte{0xCD}};
    store->insert(42, explicitPayload);
    EXPECT_EQ(store->size(), 3U);
    EXPECT_TRUE(store->contains(42));
    EXPECT_TRUE(std::ranges::equal(reader.read(42), explicitPayload));

    const std::vector<std::byte> replacementPayload{std::byte{0x11}, std::byte{0x22}, std::byte{0x33}};
    store->insert(firstId, replacementPayload);
    EXPECT_EQ(store->size(), 3U);
    EXPECT_TRUE(std::ranges::equal(reader.read(firstId), replacementPayload));
    EXPECT_EQ(store->entries().size(), 3U);

    ASSERT_EXCEPTION_ERRORCODE(std::ignore = reader.read(99), ErrorCode::CannotDeserialize);
}

/// A shared blob is stored without a copy, once per buffer: equal bytes in another buffer get their own id.
TEST(ReflectionTest, BinaryStoreSharesBlobsWithoutCopying)
{
    const auto store = std::make_shared<BinaryStore>();
    const BlobWriter writer{.store = store};
    const BlobReader reader{.store = store};

    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    const auto bytes = std::make_shared<std::byte[]>(3);
    /// NOLINTNEXTLINE(modernize-avoid-c-arrays) dynamic byte buffer requires array form
    const auto sameBytesElsewhere = std::make_shared<std::byte[]>(3);
    const Blob blob{.bytes = bytes, .size = 3};

    const auto id = writer.write(blob);
    EXPECT_EQ(writer.write(blob), id);
    EXPECT_EQ(store->size(), 1U);
    EXPECT_EQ(reader.readShared(id).bytes, blob.bytes);

    EXPECT_NE(writer.write(Blob{.bytes = sameBytesElsewhere, .size = 3}), id);
    EXPECT_EQ(store->size(), 2U);
}

TEST(ReflectionTest, BlobReaderAndWriterRejectNullStore)
{
    constexpr std::array<std::byte, 1> payload{std::byte{0x01}};
    const BlobWriter nullWriter{.store = nullptr};
    const BlobReader nullReader{.store = nullptr};

    ASSERT_EXCEPTION_ERRORCODE(std::ignore = nullWriter.write(payload), ErrorCode::CannotSerialize);
    ASSERT_EXCEPTION_ERRORCODE(std::ignore = nullWriter.write(Blob{}), ErrorCode::CannotSerialize);
    ASSERT_EXCEPTION_ERRORCODE(std::ignore = nullReader.read(0), ErrorCode::CannotDeserialize);
    ASSERT_EXCEPTION_ERRORCODE(std::ignore = nullReader.readShared(0), ErrorCode::CannotDeserialize);
}

///NOLINTEND(bugprone-unchecked-optional-access, readability-magic-numbers)
}
