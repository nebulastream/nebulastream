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

<<<<<<< HEAD
    #include <algorithm>
=======
    #include <array>
    >>>>>>> e108d42d4f (feat(COLUMNAR_LAYOUT): End-to-end support for columnar memory layout in tuple buffers)
    #include <cstddef>
    #include <cstdint>
    #include <cstring>
    #include <initializer_list>
    #include <memory>
    #include <numbers>
    #include <optional>
    #include <string>
    #include <utility>
    #include <vector>

    #include <DataTypes/DataType.hpp>
    #include <DataTypes/UnboundField.hpp>
    #include <Identifiers/Identifier.hpp>
    #include <Identifiers/Identifiers.hpp>
    #include <Interface/BufferRef/TupleBufferRef.hpp>
    #include <Interface/VariableSizedAccess.hpp>
    #include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
    #include <Runtime/BufferManager.hpp>
    #include <Runtime/TupleBuffer.hpp>
    #include <Util/Logger/LogLevel.hpp>
    #include <Util/Logger/Logger.hpp>
    #include <Util/Logger/impl/NesLogger.hpp>
    #include <Util/MemoryLayoutType.hpp>
    #include <gtest/gtest.h>
    #include <BaseUnitTest.hpp>
    #include <TestTupleBuffer.hpp>

    namespace NES
{
    namespace
    {
    constexpr uint32_t POOLED_BUFFER_SIZE = 8192;
    constexpr uint32_t NUMBER_OF_POOLED_BUFFERS = 1024;
    constexpr NES::BufferAlignment BUFFER_ALIGNMENT{64};
    constexpr double UNPOOLED_MEMORY_FRACTION = 0.9;
    constexpr size_t TOTAL_MEMORY_IN_BYTES = 10 * static_cast<size_t>(NUMBER_OF_POOLED_BUFFERS) * POOLED_BUFFER_SIZE;
    }

    class TestTupleBufferTest : public Testing::BaseUnitTest
    {
    public:
        static void SetUpTestSuite()
        {
            Logger::setupLogging("TestTupleBufferTest.log", LogLevel::LOG_DEBUG);
            NES_INFO("Setup TestTupleBufferTest class.");
        }

        static void TearDownTestSuite() { NES_INFO("Tear down TestTupleBufferTest class."); }

        void SetUp() override
        {
            Testing::BaseUnitTest::SetUp();
            bufferManager = BufferManager::create(
                TOTAL_MEMORY_IN_BYTES,
                UNPOOLED_MEMORY_FRACTION,
                BUFFER_ALIGNMENT,
                POOLED_BUFFER_SIZE,
                std::make_shared<NesDefaultMemoryAllocator>());
        }

        std::shared_ptr<BufferManager> bufferManager;
    };

    /// NOLINTBEGIN(readability-magic-numbers)

    TEST_F(TestTupleBufferTest, AppendAndReadSingleField)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("value"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int64_t{42});

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_EQ(view[0]["value"].as<int64_t>(), 42);
    }

    TEST_F(TestTupleBufferTest, AppendAndReadMultipleFields)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("a"), DataType::Type::INT64},
            UnqualifiedUnboundField{Identifier::parse("b"), DataType::Type::UINT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int64_t{100}, uint32_t{200});

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_EQ(view[0]["a"].as<int64_t>(), 100);
        EXPECT_EQ(view[0]["b"].as<uint32_t>(), 200);
    }

    TEST_F(TestTupleBufferTest, AppendMultipleRecords)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("x"), DataType::Type::INT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int32_t{10});
        view.append(int32_t{20});
        view.append(int32_t{30});

        ASSERT_EQ(view.getNumberOfTuples(), 3);
        EXPECT_EQ(view[0]["x"].as<int32_t>(), 10);
        EXPECT_EQ(view[1]["x"].as<int32_t>(), 20);
        EXPECT_EQ(view[2]["x"].as<int32_t>(), 30);
    }

    TEST_F(TestTupleBufferTest, IndexedWriteAndRead)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("val"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        /// Append a record to have at least one tuple.
        view.append(int64_t{0});

        /// Overwrite via indexed access.
        view[0]["val"] = Testing::FieldValue(int64_t{999});

        EXPECT_EQ(view[0]["val"].as<int64_t>(), 999);
    }

    TEST_F(TestTupleBufferTest, OutOfBoundsThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("f"), DataType::Type::INT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int32_t{1});
        view.append(int32_t{2});
        view.append(int32_t{3});

        EXPECT_ANY_THROW(view[5]);
    }

    TEST_F(TestTupleBufferTest, UnknownFieldThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("exists"), DataType::Type::INT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int32_t{1});

        EXPECT_ANY_THROW(view[0]["nonexistent"]);
    }

    TEST_F(TestTupleBufferTest, TypeMismatchThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("i64"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(int64_t{1});

        /// Assigning int32_t to an INT64 field should throw.
        EXPECT_ANY_THROW(view[0]["i64"] = Testing::FieldValue(int32_t{42}));
    }

    TEST_F(TestTupleBufferTest, DanglingFieldViewThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("f"), DataType::Type::INT32}};
        Testing::TestTupleBuffer ttb(schema);

        Testing::FieldView captured;
        {
            auto buffer = bufferManager->getBufferBlocking();
            auto view = ttb.open(buffer);
            view.append(int32_t{42});
            captured = view[0]["f"];
        }

        /// The view's impl has been destroyed; using the captured FieldView should throw.
        EXPECT_ANY_THROW(captured.as<int32_t>());
    }

    TEST_F(TestTupleBufferTest, StringField)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("name"), DataType::Type::VARSIZED}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());

        view.append(std::string("hello world"));

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_EQ(view[0]["name"].as<std::string>(), "hello world");
    }

    TEST_F(TestTupleBufferTest, MixedFixedAndVarSizedFields)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("id"), DataType::Type::INT64},
            UnqualifiedUnboundField{Identifier::parse("label"), DataType::Type::VARSIZED}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());

        view.append(int64_t{1}, std::string("first"));
        view.append(int64_t{2}, std::string("second"));

        ASSERT_EQ(view.getNumberOfTuples(), 2);
        EXPECT_EQ(view[0]["id"].as<int64_t>(), 1);
        EXPECT_EQ(view[0]["label"].as<std::string>(), "first");
        EXPECT_EQ(view[1]["id"].as<int64_t>(), 2);
        EXPECT_EQ(view[1]["label"].as<std::string>(), "second");
    }

    TEST_F(TestTupleBufferTest, BooleanField)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("flag"), DataType::Type::BOOLEAN}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(true);
        view.append(false);

        ASSERT_EQ(view.getNumberOfTuples(), 2);
        EXPECT_EQ(view[0]["flag"].as<bool>(), true);
        EXPECT_EQ(view[1]["flag"].as<bool>(), false);
    }

    TEST_F(TestTupleBufferTest, FloatingPointFields)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("f32"), DataType::Type::FLOAT32},
            UnqualifiedUnboundField{Identifier::parse("f64"), DataType::Type::FLOAT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        view.append(3.14F, std::numbers::e);

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_FLOAT_EQ(view[0]["f32"].as<float>(), 3.14F);
        EXPECT_DOUBLE_EQ(view[0]["f64"].as<double>(), std::numbers::e);
    }

    /// Plain int literals are implicitly cast to the schema's field types.
    TEST_F(TestTupleBufferTest, AppendImplicitCastFromInt)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("a"), DataType::Type::INT64},
            UnqualifiedUnboundField{Identifier::parse("b"), DataType::Type::UINT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        /// 10 and 200 are plain int, cast to int64_t and uint32_t by the schema.
        view.append(10, 200);

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_EQ(view[0]["a"].as<int64_t>(), 10);
        EXPECT_EQ(view[0]["b"].as<uint32_t>(), 200);
    }

    /// Multiple records with implicit casts across different numeric types.
    TEST_F(TestTupleBufferTest, AppendImplicitCastMultipleRecords)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("i8"), DataType::Type::INT8},
            UnqualifiedUnboundField{Identifier::parse("u64"), DataType::Type::UINT64},
            UnqualifiedUnboundField{Identifier::parse("f32"), DataType::Type::FLOAT32}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        /// All plain literals — int, int, double — cast to int8_t, uint64_t, float.
        view.append(42, 999, 3.14);
        view.append(-1, 0, 0.0);

        ASSERT_EQ(view.getNumberOfTuples(), 2);
        EXPECT_EQ(view[0]["i8"].as<int8_t>(), 42);
        EXPECT_EQ(view[0]["u64"].as<uint64_t>(), 999U);
        EXPECT_FLOAT_EQ(view[0]["f32"].as<float>(), 3.14F);
        EXPECT_EQ(view[1]["i8"].as<int8_t>(), -1);
        EXPECT_EQ(view[1]["u64"].as<uint64_t>(), 0U);
        EXPECT_FLOAT_EQ(view[1]["f32"].as<float>(), 0.0F);
    }

    /// String literals (const char[]) are implicitly converted to std::string for VARSIZED fields.
    TEST_F(TestTupleBufferTest, AppendImplicitCastStringLiteral)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("id"), DataType::Type::INT32},
            UnqualifiedUnboundField{Identifier::parse("name"), DataType::Type::VARSIZED}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());

        /// 1 is plain int → INT32, "alice" is const char[] → VARSIZED string.
        view.append(1, "alice");

        ASSERT_EQ(view.getNumberOfTuples(), 1);
        EXPECT_EQ(view[0]["id"].as<int32_t>(), 1);
        EXPECT_EQ(view[0]["name"].as<std::string>(), "alice");
    }

    /// Assigning a string to a numeric field via append should throw.
    TEST_F(TestTupleBufferTest, AppendImplicitCastStringToNumericThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("value"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);

        EXPECT_ANY_THROW(view.append("not a number"));
    }

    /// Nullable fields: append accepts plain values, std::optional, and std::nullopt; reads
    /// require the std::optional<T> form and return nullopt for null values.
    TEST_F(TestTupleBufferTest, NullableFieldRoundTrip)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("v"), DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());

        /// Plain value → non-null write
        view.append(int64_t{42});
        /// std::optional with value → non-null write
        view.append(std::optional<int64_t>{7});
        /// std::nullopt → null write
        view.append(std::nullopt);
        /// Empty std::optional → null write
        view.append(std::optional<int64_t>{});

        ASSERT_EQ(view.getNumberOfTuples(), 4);
        EXPECT_EQ(view[0]["v"].as<std::optional<int64_t>>(), std::optional<int64_t>{42});
        EXPECT_EQ(view[1]["v"].as<std::optional<int64_t>>(), std::optional<int64_t>{7});
        EXPECT_FALSE(view[2]["v"].as<std::optional<int64_t>>().has_value());
        EXPECT_FALSE(view[3]["v"].as<std::optional<int64_t>>().has_value());
    }

    /// Reading a nullable field with the non-optional form must fail.
    TEST_F(TestTupleBufferTest, NullableFieldReadWithoutOptionalThrows)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("v"), DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());
        view.append(int64_t{42});

        EXPECT_ANY_THROW(view[0]["v"].as<int64_t>());
    }

    /// Reading a non-nullable field with the optional form must fail.
    TEST_F(TestTupleBufferTest, NonNullableFieldReadWithOptionalThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("v"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());
        view.append(int64_t{42});

        EXPECT_ANY_THROW(view[0]["v"].as<std::optional<int64_t>>());
    }

    /// Writing null to a non-nullable field must fail (both via append and assignment).
    TEST_F(TestTupleBufferTest, NullWriteToNonNullableFieldThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("v"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());
        view.append(int64_t{1});

        EXPECT_ANY_THROW(view.append(std::nullopt));
        EXPECT_ANY_THROW(view[0]["v"] = std::nullopt);
    }

    /// `as<T>` with the wrong underlying type must fail even on a non-nullable field.
    TEST_F(TestTupleBufferTest, GetWithWrongTypeThrows)
    {
        auto schema = Testing::TestSchema{UnqualifiedUnboundField{Identifier::parse("v"), DataType::Type::INT64}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());
        view.append(int64_t{42});

        EXPECT_ANY_THROW(view[0]["v"].as<int32_t>());
    }

    /// Nullable VARSIZED — null and non-null payloads round-trip correctly.
    TEST_F(TestTupleBufferTest, NullableVarsizedRoundTrip)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("s"), DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE}}};
        Testing::TestTupleBuffer ttb(schema);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());
        view.append(std::string{"hello"});
        view.append(std::nullopt);

        ASSERT_EQ(view.getNumberOfTuples(), 2);
        EXPECT_EQ(view[0]["s"].as<std::optional<std::string>>(), std::optional<std::string>{"hello"});
        EXPECT_FALSE(view[1]["s"].as<std::optional<std::string>>().has_value());
    }

    /// Repeated writes fill the last child buffer back to back and start a new child buffer once a value no longer fits
    TEST_F(TestTupleBufferTest, WriteVarSizedFillsChildBufferThenStartsNewOne)
    {
        constexpr size_t valueSize = 100;
        constexpr size_t valuesPerChild = POOLED_BUFFER_SIZE / valueSize;
        auto buffer = bufferManager->getBufferBlocking();

        for (size_t i = 0; i <= valuesPerChild; ++i)
        {
            const std::vector value(valueSize, static_cast<std::byte>(i));
            const auto access = TupleBufferRef::writeVarSized(buffer, *bufferManager, value);

            const auto expectedChild = i < valuesPerChild ? 0 : 1;
            const auto expectedOffset = i < valuesPerChild ? i * valueSize : 0;
            EXPECT_EQ(access.getIndex().getRawValue(), expectedChild);
            EXPECT_EQ(access.getOffset().getRawOffset(), expectedOffset);
            EXPECT_EQ(access.getSize().getRawSize(), valueSize);
            EXPECT_TRUE(std::ranges::equal(TupleBufferRef::loadAssociatedVarSizedValue(buffer, access), value));
        }
        EXPECT_EQ(buffer.getNumberOfChildBuffers(), 2);
        EXPECT_EQ(buffer.loadChildBuffer(ChildBufferIndex{0}).getNumberOfTuples(), valuesPerChild * valueSize);
        EXPECT_EQ(buffer.loadChildBuffer(ChildBufferIndex{1}).getNumberOfTuples(), valueSize);
    }

    /// A value that exactly reaches the end of the last child buffer still goes into it
    TEST_F(TestTupleBufferTest, WriteVarSizedFillsChildBufferToTheEnd)
    {
        auto buffer = bufferManager->getBufferBlocking();
        const std::vector almostFull(POOLED_BUFFER_SIZE - 1, std::byte{1});
        const std::vector oneByte(1, std::byte{2});
        const std::vector anotherByte(1, std::byte{3});

        const auto first = TupleBufferRef::writeVarSized(buffer, *bufferManager, almostFull);
        const auto second = TupleBufferRef::writeVarSized(buffer, *bufferManager, oneByte);
        const auto third = TupleBufferRef::writeVarSized(buffer, *bufferManager, anotherByte);

        EXPECT_EQ(first.getIndex().getRawValue(), 0);
        EXPECT_EQ(second.getIndex().getRawValue(), 0);
        EXPECT_EQ(second.getOffset().getRawOffset(), almostFull.size());
        EXPECT_EQ(third.getIndex().getRawValue(), 1);
        EXPECT_EQ(third.getOffset().getRawOffset(), 0);
        EXPECT_EQ(buffer.loadChildBuffer(ChildBufferIndex{0}).getNumberOfTuples(), POOLED_BUFFER_SIZE);
        EXPECT_TRUE(std::ranges::equal(TupleBufferRef::loadAssociatedVarSizedValue(buffer, second), oneByte));
        EXPECT_TRUE(std::ranges::equal(TupleBufferRef::loadAssociatedVarSizedValue(buffer, third), anotherByte));
    }

    /// A value of exactly the pooled buffer size goes into a pooled buffer, not an unpooled one
    TEST_F(TestTupleBufferTest, WriteVarSizedUsesPooledBufferForValueOfBufferSize)
    {
        auto buffer = bufferManager->getBufferBlocking();
        const std::vector value(POOLED_BUFFER_SIZE, std::byte{1});
        const auto availableBefore = bufferManager->getNumberOfAvailableBuffers();
        const auto unpooledBefore = bufferManager->getNumOfUnpooledBuffers();

        const auto access = TupleBufferRef::writeVarSized(buffer, *bufferManager, value);

        EXPECT_EQ(bufferManager->getNumberOfAvailableBuffers(), availableBefore - 1);
        EXPECT_EQ(bufferManager->getNumOfUnpooledBuffers(), unpooledBefore);
        EXPECT_EQ(buffer.loadChildBuffer(access.getIndex()).getBufferSize(), POOLED_BUFFER_SIZE);
        EXPECT_TRUE(std::ranges::equal(TupleBufferRef::loadAssociatedVarSizedValue(buffer, access), value));
    }

    /// Columnar layout: Fixed-sized, nullable and VARSIZED fields round-trip through the ColumnTupleBufferRef.
    TEST_F(TestTupleBufferTest, ColumnarLayoutMixedFieldsRoundTrip)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("id"), DataType::Type::INT64},
            UnqualifiedUnboundField{Identifier::parse("flag"), DataType::Type::BOOLEAN},
            UnqualifiedUnboundField{Identifier::parse("f64"), DataType{DataType::Type::FLOAT64, DataType::NULLABLE::IS_NULLABLE}},
            UnqualifiedUnboundField{Identifier::parse("label"), DataType::Type::VARSIZED}};
        Testing::TestTupleBuffer ttb(schema, MemoryLayoutType::COLUMNAR_LAYOUT);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer, bufferManager.get());

        view.append(int64_t{1}, true, 1.5, std::string("first"));
        view.append(int64_t{2}, false, std::nullopt, std::string("second"));
        view.append(int64_t{3}, true, 3.5, std::string("third"));

        ASSERT_EQ(view.getNumberOfTuples(), 3);
        EXPECT_EQ(view[0]["id"].as<int64_t>(), 1);
        EXPECT_EQ(view[0]["flag"].as<bool>(), true);
        EXPECT_EQ(view[0]["f64"].as<std::optional<double>>(), std::optional<double>{1.5});
        EXPECT_EQ(view[0]["label"].as<std::string>(), "first");
        EXPECT_EQ(view[1]["id"].as<int64_t>(), 2);
        EXPECT_EQ(view[1]["flag"].as<bool>(), false);
        EXPECT_FALSE(view[1]["f64"].as<std::optional<double>>().has_value());
        EXPECT_EQ(view[1]["label"].as<std::string>(), "second");
        EXPECT_EQ(view[2]["id"].as<int64_t>(), 3);
        EXPECT_EQ(view[2]["flag"].as<bool>(), true);
        EXPECT_EQ(view[2]["f64"].as<std::optional<double>>(), std::optional<double>{3.5});
        EXPECT_EQ(view[2]["label"].as<std::string>(), "third");
    }

    /// Columnar layout places the values of one field back to back: The value of field1 of tuple i lives at byte i * sizeof(field1) of the tuple buffer.
    TEST_F(TestTupleBufferTest, ColumnarLayoutStoresFieldsColumnMajor)
    {
        auto schema = Testing::TestSchema{
            UnqualifiedUnboundField{Identifier::parse("a"), DataType::Type::INT64},
            UnqualifiedUnboundField{Identifier::parse("b"), DataType::Type::INT32}};
        Testing::TestTupleBuffer ttb(schema, MemoryLayoutType::COLUMNAR_LAYOUT);

        auto buffer = bufferManager->getBufferBlocking();
        auto view = ttb.open(buffer);
        view.append(int64_t{10}, int32_t{100});
        view.append(int64_t{20}, int32_t{200});
        view.append(int64_t{30}, int32_t{300});

        const auto bytes = std::as_const(buffer).getAvailableMemoryArea<std::byte>();
        constexpr auto tupleSize = sizeof(int64_t) + sizeof(int32_t);
        const auto capacity = POOLED_BUFFER_SIZE / tupleSize;

        std::array<int64_t, 3> columnA{};
        std::memcpy(columnA.data(), bytes.data(), sizeof(columnA));
        EXPECT_EQ(columnA, (std::array<int64_t, 3>{10, 20, 30}));

        std::array<int32_t, 3> columnB{};
        std::memcpy(columnB.data(), bytes.data() + (capacity * sizeof(int64_t)), sizeof(columnB));
        EXPECT_EQ(columnB, (std::array<int32_t, 3>{100, 200, 300}));
    }

    /// NOLINTEND(readability-magic-numbers)
}
