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
#include <any>
#include <array>
#include <compare>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <exception> /// NOLINT(misc-include-cleaner): required by rapidcheck/Gen.hpp under libc++
#include <iterator>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <random>
#include <span>
#include <string>
#include <tuple>
#include <utility>
#include <vector>
#include <rapidcheck.h>
#include <DataTypes/DataType.hpp>
#include <DataTypes/VarVal.hpp>
#include <DataTypes/VariableSizedData.hpp>
#include <Interface/Record.hpp>
#include <Interface/RowHeap/RowHeap.hpp>
#include <Interface/RowHeap/RowHeapRef.hpp>
#include <Interface/VariableSizedAccess.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h> /// NOLINT(misc-include-cleaner): consumed by rapidcheck/gtest.h
#include <rapidcheck/gtest.h>
#include <DataStructureTestUtils.hpp>
#include <TestableRowHeap.hpp>
#include <function.hpp>
#include <select.hpp>
#include <val.hpp>
#include <val_arith.hpp>
#include <val_bool.hpp>

namespace NES
{
namespace
{
/// A row is a UINT64 key, a UINT64 sequence number that makes every row distinct, and the access to a variable-sized value.
/// Rows come first by smaller key, then by smaller sequence number, so the heap keeps the first rows and its root is the last.
constexpr uint64_t KEY_OFFSET = 0;
constexpr uint64_t SEQUENCE_OFFSET = sizeof(uint64_t);
constexpr uint64_t VALUE_OFFSET = 2 * sizeof(uint64_t);
constexpr uint64_t ROW_SIZE = (2 * sizeof(uint64_t)) + sizeof(VariableSizedAccess);

struct Row
{
    uint64_t key;
    uint64_t sequence;
    std::string value;

    friend auto operator<=>(const Row& lhs, const Row& rhs) { return std::tie(lhs.key, lhs.sequence) <=> std::tie(rhs.key, rhs.sequence); }

    friend bool operator==(const Row& lhs, const Row& rhs) = default;
};

uint64_t readUInt64(const int8_t* row, const uint64_t offset)
{
    uint64_t value = 0;
    std::memcpy(&value, row + offset, sizeof(value));
    return value;
}

bool comesBefore(const int8_t* first, const int8_t* second)
{
    return std::tuple{readUInt64(first, KEY_OFFSET), readUInt64(first, SEQUENCE_OFFSET)}
    < std::tuple{readUInt64(second, KEY_OFFSET), readUInt64(second, SEQUENCE_OFFSET)};
}

TupleBuffer createHeap(BufferManager& bufferManager, const uint64_t capacity, const uint64_t varSizedPageSize)
{
    auto buffer = bufferManager.getUnpooledBuffer(RowHeap::getMainBufferSize(capacity, ROW_SIZE)).value();
    const std::vector<uint64_t> varSizedFieldOffsets{VALUE_OFFSET};
    RowHeap::init(buffer, bufferManager, capacity, ROW_SIZE, varSizedPageSize, varSizedFieldOffsets);
    return buffer;
}

/// Writes the row as the pending row and adds it if the heap is not full or the row comes before the root.
void insert(BufferManager& bufferManager, const TupleBuffer& buffer, const Row& row)
{
    auto heap = RowHeap::load(buffer);
    auto* pending = heap.clearPending();
    std::memcpy(pending + KEY_OFFSET, &row.key, sizeof(row.key));
    std::memcpy(pending + SEQUENCE_OFFSET, &row.sequence, sizeof(row.sequence));
    const auto access = heap.storeVarSized(bufferManager, std::as_bytes(std::span{row.value}));
    std::memcpy(pending + VALUE_OFFSET, &access, sizeof(access));
    if (heap.size() < heap.capacity())
    {
        heap.pushPending(comesBefore);
    }
    else if (comesBefore(pending, heap.row(0)))
    {
        heap.replacePendingTop(comesBefore);
    }
}

Row readRow(const TupleBuffer& buffer, const uint64_t index)
{
    const auto* row = RowHeap::load(buffer).row(index);
    VariableSizedAccess access;
    std::memcpy(&access, row + VALUE_OFFSET, sizeof(access));
    const auto varSized = buffer.loadChildBuffer(access.getIndex());
    const auto* data = reinterpret_cast<const char*>(varSized.getAvailableMemoryArea<>().data()); /// NOLINT
    return Row{
        .key = readUInt64(row, KEY_OFFSET),
        .sequence = readUInt64(row, SEQUENCE_OFFSET),
        .value = std::string{data + access.getOffset().getRawOffset(), access.getSize().getRawSize()}};
}

std::vector<Row> readRows(const TupleBuffer& buffer)
{
    std::vector<Row> rows;
    for (uint64_t index = 0; index < RowHeap::load(buffer).size(); ++index)
    {
        rows.push_back(readRow(buffer, index));
    }
    return rows;
}

std::string valueFor(const uint64_t key, const uint64_t size)
{
    return fmt::format("{:0>{}}", key, size);
}
}

TEST(RowHeapTest, KeepsTheFirstRowsAndSortsThem)
{
    const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
    const auto buffer = createHeap(*bufferManager, 3, 256);
    std::vector<uint64_t> keys(50);
    std::ranges::iota(keys, 1);
    /// NOLINTNEXTLINE(bugprone-random-generator-seed) deterministic test input
    std::ranges::shuffle(keys, std::mt19937{42});
    for (const auto key : keys)
    {
        insert(*bufferManager, buffer, Row{.key = key, .sequence = 0, .value = valueFor(key, 100)});
    }

    auto heap = RowHeap::load(buffer);
    heap.sortRows(comesBefore);
    ASSERT_EQ(heap.size(), 3);
    for (uint64_t index = 0; index < heap.size(); ++index)
    {
        EXPECT_EQ(readRow(buffer, index), (Row{.key = index + 1, .sequence = 0, .value = valueFor(index + 1, 100)}));
    }
}

TEST(RowHeapTest, CompactionKeepsTheVariableSizedDataBounded)
{
    constexpr uint64_t capacity = 4;
    constexpr uint64_t valueSize = 100;
    constexpr uint64_t pageSize = 256;
    const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
    const auto buffer = createHeap(*bufferManager, capacity, pageSize);
    /// Descending keys: every new row replaces the root, so every insert turns a value into garbage.
    const auto oldVarSized = buffer.loadChildBuffer(ChildBufferIndex{0});
    for (uint64_t key = 1000; key > 0; --key)
    {
        insert(*bufferManager, buffer, Row{.key = key, .sequence = 0, .value = valueFor(key, valueSize)});
        const auto heap = RowHeap::load(buffer);
        EXPECT_LE(heap.getVarSizedBytesUsed(), heap.getVarSizedCapacity());
        EXPECT_LE(heap.getVarSizedCapacity(), std::max(pageSize, 2 * ((capacity + 1) * valueSize)));
    }
    /// Compaction replaced the first variable-sized buffer instead of adding children, so only this test still holds it.
    EXPECT_EQ(buffer.getNumberOfChildBuffers(), 1);
    EXPECT_EQ(oldVarSized.getReferenceCounter(), 1);
}

/// Inserts random rows, with repeated keys and values of any size including empty ones, into heaps of up to 1024 rows. After every
/// insert, it checks the size, the heap order and the bound on the variable-sized data; every 64 inserts and at the end, it compares
/// the rows and their values with the first rows of all rows so far.
RC_GTEST_PROP(RowHeapPropertyTest, keepsTheFirstRowsWithTheirValues, ())
{
    /// Small heaps fill and replace their rows early, large ones exercise deep sifts and large compactions.
    const auto capacity = *rc::gen::oneOf(rc::gen::inRange<uint64_t>(1, 17), rc::gen::inRange<uint64_t>(1, 1025)).as("capacity");
    const auto pageSize = *rc::gen::element<uint64_t>(16, 256, 4096).as("variable-sized page size");
    const auto maxValueSize = *rc::gen::inRange<uint64_t>(0, 300).as("maximal value size");
    const auto numberOfRows = *rc::gen::inRange<uint64_t>(0, 3000).as("number of rows");
    const auto maxKey = *rc::gen::inRange<uint64_t>(1, 2000).as("maximal key");
    const auto bufferManager = TestUtils::createBufferManager(4096, 4096);
    const auto buffer = createHeap(*bufferManager, capacity, pageSize);

    /// The first rows so far: an ordered set that drops its last row once it holds more than capacity rows.
    std::vector<Row> expected;
    const auto compareWithExpected = [&]
    {
        auto actual = readRows(buffer);
        std::ranges::sort(actual);
        RC_ASSERT(actual == expected);
    };
    for (uint64_t sequence = 0; sequence < numberOfRows; ++sequence)
    {
        const auto key = *rc::gen::inRange<uint64_t>(0, maxKey);
        const auto valueSize = *rc::gen::inRange<uint64_t>(0, maxValueSize + 1);
        const Row row{.key = key, .sequence = sequence, .value = valueFor(key, valueSize).substr(0, valueSize)};
        insert(*bufferManager, buffer, row);
        expected.insert(std::ranges::upper_bound(expected, row), row);
        if (expected.size() > capacity)
        {
            expected.pop_back();
        }

        const auto heap = RowHeap::load(buffer);
        RC_ASSERT(heap.size() == expected.size());
        for (uint64_t index = 1; index < heap.size(); ++index)
        {
            RC_ASSERT(not comesBefore(heap.row((index - 1) / 2), heap.row(index)));
        }
        RC_ASSERT(heap.getVarSizedBytesUsed() <= heap.getVarSizedCapacity());
        RC_ASSERT(heap.getVarSizedCapacity() <= std::max(pageSize, 2 * ((capacity + 2) * maxValueSize)));
        RC_ASSERT(buffer.getNumberOfChildBuffers() == 1);
        if (sequence % 64 == 0)
        {
            compareWithExpected();
        }
    }
    compareWithExpected();

    auto heap = RowHeap::load(buffer);
    heap.sortRows(comesBefore);
    RC_ASSERT(readRows(buffer) == expected);
}

namespace
{
/// Set up logging once for the process so rapidcheck's ~100 trials don't re-install the global logger.
void ensureLoggingSetup()
{
    static std::once_flag flag;
    std::call_once(flag, [] { Logger::setupLogging("RowHeapTest.log", LogLevel::LOG_DEBUG); });
}

constexpr std::array SORT_KEY_TYPES = {
    DataType::Type::UINT8,
    DataType::Type::UINT16,
    DataType::Type::UINT32,
    DataType::Type::UINT64,
    DataType::Type::INT8,
    DataType::Type::INT16,
    DataType::Type::INT32,
    DataType::Type::INT64,
    DataType::Type::VARSIZED,
};

/// 3-way comparison (-1 / 0 / +1) matching DataStructureTestUtils::compareAnyField (NULL < non-NULL).
nautilus::val<int8_t> compareKeyField(const VarVal& lhs, const VarVal& rhs, const DataType& keyType)
{
    nautilus::val<int8_t> valueCmp{0};
    if (keyType.type == DataType::Type::VARSIZED)
    {
        const auto lhsData = lhs.getRawValueAs<VariableSizedData>();
        const auto rhsData = rhs.getRawValueAs<VariableSizedData>();
        valueCmp = nautilus::invoke(
            +[](const int8_t* lhsPtr, const uint64_t lhsSize, const int8_t* rhsPtr, const uint64_t rhsSize) -> int8_t
            {
                const auto minLen = std::min(lhsSize, rhsSize);
                const int cmp = minLen == 0 ? 0 : std::memcmp(lhsPtr, rhsPtr, minLen);
                if (cmp != 0)
                {
                    return cmp < 0 ? int8_t{-1} : int8_t{1};
                }
                if (lhsSize < rhsSize)
                {
                    return int8_t{-1};
                }
                return lhsSize > rhsSize ? int8_t{1} : int8_t{0};
            },
            lhsData.getContent(),
            lhsData.getSize(),
            rhsData.getContent(),
            rhsData.getSize());
    }
    else
    {
        const auto less = (lhs < rhs).getRawValueAs<nautilus::val<bool>>();
        const auto greater = (rhs < lhs).getRawValueAs<nautilus::val<bool>>();
        valueCmp = nautilus::select(
            less, nautilus::val<int8_t>{-1}, nautilus::select(greater, nautilus::val<int8_t>{1}, nautilus::val<int8_t>{0}));
    }

    if (not keyType.nullable)
    {
        return valueCmp;
    }
    const auto lhsNull = lhs.isNull();
    const auto rhsNull = rhs.isNull();
    return nautilus::select(
        lhsNull and rhsNull,
        nautilus::val<int8_t>{0},
        nautilus::select(lhsNull, nautilus::val<int8_t>{-1}, nautilus::select(rhsNull, nautilus::val<int8_t>{1}, valueCmp)));
}

RowHeapComparator::RecordComparator makeKeySequenceComparator(
    const Record::RecordFieldIdentifier& keyField,
    const DataType& keyType,
    const Record::RecordFieldIdentifier& sequenceField,
    const bool descending)
{
    return [keyField, keyType, sequenceField, descending](const Record& first, const Record& second) -> nautilus::val<bool>
    {
        const auto cmp = compareKeyField(first.read(keyField), second.read(keyField), keyType);
        const auto keyWins = descending ? (cmp == nautilus::val<int8_t>{1}) : (cmp == nautilus::val<int8_t>{-1});
        const auto keyLoses = descending ? (cmp == nautilus::val<int8_t>{-1}) : (cmp == nautilus::val<int8_t>{1});
        const auto seqLess = (first.read(sequenceField) < second.read(sequenceField)).getRawValueAs<nautilus::val<bool>>();
        return nautilus::select(keyWins, nautilus::val<bool>{true}, nautilus::select(keyLoses, nautilus::val<bool>{false}, seqLess));
    };
}

bool anyVecComesBefore(const TestUtils::AnyVec& lhs, const TestUtils::AnyVec& rhs, const DataType& keyType, const bool descending)
{
    const int cmp = TestUtils::compareAnyField(lhs[0], rhs[0], keyType);
    if (cmp != 0)
    {
        return descending ? (cmp > 0) : (cmp < 0);
    }
    return std::any_cast<uint64_t>(lhs[1]) < std::any_cast<uint64_t>(rhs[1]);
}

void keepsTopRowsForRandomSchemasProperty(const TestUtils::EngineMode mode)
{
    /// Schema: [field0 = random sort key, field1 = UINT64 sequence tie-breaker, field2.. = 0..10 random payload fields].
    const auto keyBaseType = *rc::gen::elementOf(SORT_KEY_TYPES).as("key type");
    const auto keyNullable
        = *rc::gen::arbitrary<bool>().as("key nullable") ? DataType::NULLABLE::IS_NULLABLE : DataType::NULLABLE::NOT_NULLABLE;
    const DataType keyType{keyBaseType, keyNullable};
    const bool descending = *rc::gen::arbitrary<bool>().as("descending");

    const auto payloadTypes = *TestUtils::genDataTypeSchema(TestUtils::ALL_VALUE_TYPES, 0, 10).as("payload types");
    std::vector<DataType> fieldTypes;
    fieldTypes.reserve(2 + payloadTypes.size());
    fieldTypes.push_back(keyType);
    fieldTypes.emplace_back(DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE);
    fieldTypes.insert(fieldTypes.end(), payloadTypes.begin(), payloadTypes.end());

    const auto capacity = *rc::gen::oneOf(rc::gen::inRange<uint64_t>(1, 9), rc::gen::inRange<uint64_t>(1, 65)).as("capacity");
    const auto pageSize = *rc::gen::element<uint64_t>(16, 64, 256, 4096).as("variable-sized page size");
    const auto numberOfRows = *rc::gen::inRange<uint64_t>(0, 150).as("number of rows");

    const auto schema = TestUtils::createSchemaFromDataTypes(fieldTypes);
    const auto keyField = schema.begin()->getFullyQualifiedName();
    const auto sequenceField = std::next(schema.begin())->getFullyQualifiedName();

    const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
    TestUtils::TestableRowHeap heap{
        fieldTypes, *bufferManager, mode, capacity, pageSize, makeKeySequenceComparator(keyField, keyType, sequenceField, descending)};

    const auto modelLess
        = [&](const TestUtils::AnyVec& lhs, const TestUtils::AnyVec& rhs) { return anyVecComesBefore(lhs, rhs, keyType, descending); };

    std::vector<TestUtils::AnyVec> expected;
    for (uint64_t sequence = 0; sequence < numberOfRows; ++sequence)
    {
        auto record = *TestUtils::genAnyVec(fieldTypes);
        record[1] = std::any{sequence};
        heap.insert(record);

        expected.insert(std::ranges::upper_bound(expected, record, modelLess), std::move(record));
        if (expected.size() > capacity)
        {
            expected.pop_back();
        }

        RC_ASSERT(heap.size() == expected.size());
        RC_ASSERT(heap.buffer().getNumberOfChildBuffers() == 1);
        const auto raw = heap.raw();
        RC_ASSERT(raw.getVarSizedBytesUsed() <= raw.getVarSizedCapacity());
    }

    heap.sortRows();
    const auto actual = heap.toVector();
    RC_ASSERT(actual.size() == expected.size());
    for (size_t i = 0; i < actual.size(); ++i)
    {
        RC_ASSERT(TestUtils::anyVecsEqual(actual[i], expected[i], fieldTypes));
        RC_ASSERT(TestUtils::anyVecsEqual(heap.readAt(i), expected[i], fieldTypes));
    }
}
} /// anonymous namespace

TEST(RowHeapTest, KeepsTopKWithMixedFixedNullableAndVarSizedColumns)
{
    ensureLoggingSetup();
    /// Intentionally place nullable INT8 before VARSIZED fields so VariableSizedAccess slots sit at unaligned offsets.
    const std::vector<DataType> fieldTypes{
        DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE},
        DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE},
        DataType{DataType::Type::INT8, DataType::NULLABLE::IS_NULLABLE},
        DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE},
        DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE},
    };
    const auto schema = TestUtils::createSchemaFromDataTypes(fieldTypes);
    const auto keyField = schema.begin()->getFullyQualifiedName();
    const auto sequenceField = std::next(schema.begin())->getFullyQualifiedName();

    for (const auto mode : {TestUtils::EngineMode::Compiler, TestUtils::EngineMode::Interpreter})
    {
        const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
        TestUtils::TestableRowHeap heap{
            fieldTypes, *bufferManager, mode, 3, 32, makeKeySequenceComparator(keyField, fieldTypes[0], sequenceField, true)};

        const std::vector<TestUtils::AnyVec> rows{
            {uint64_t{10}, uint64_t{0}, std::optional<int8_t>{int8_t{1}}, std::optional<std::string>{}, std::string(40, 'a')},
            {uint64_t{50}, uint64_t{1}, std::optional<int8_t>{}, std::optional<std::string>{"fifty-payload"}, std::string{""}},
            {uint64_t{30}, uint64_t{2}, std::optional<int8_t>{int8_t{-7}}, std::optional<std::string>{""}, std::string(50, 'b')},
            {uint64_t{50}, uint64_t{3}, std::optional<int8_t>{int8_t{42}}, std::optional<std::string>{}, std::string{"tie-later"}},
            {uint64_t{20}, uint64_t{4}, std::optional<int8_t>{int8_t{5}}, std::optional<std::string>{"dropped"}, std::string(60, 'c')},
            {uint64_t{40}, uint64_t{5}, std::optional<int8_t>{int8_t{9}}, std::optional<std::string>{"forty"}, std::string{"ok"}},
        };
        for (const auto& row : rows)
        {
            heap.insert(row);
        }

        ASSERT_EQ(heap.size(), 3);
        EXPECT_EQ(heap.buffer().getNumberOfChildBuffers(), 1);
        heap.sortRows();
        const auto actual = heap.toVector();
        ASSERT_EQ(actual.size(), 3);
        /// Descending by key, then ascending by sequence: (50, 1), (50, 3), (40, 5).
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[0], rows[1], fieldTypes));
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[1], rows[3], fieldTypes));
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[2], rows[5], fieldTypes));
    }
}

TEST(RowHeapTest, OrdersByVarSizedColumnAndCompacts)
{
    ensureLoggingSetup();
    const std::vector<DataType> fieldTypes{
        DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE},
        DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE},
        DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE},
    };
    const auto schema = TestUtils::createSchemaFromDataTypes(fieldTypes);
    const auto keyField = schema.begin()->getFullyQualifiedName();
    const auto sequenceField = std::next(schema.begin())->getFullyQualifiedName();

    for (const auto mode : {TestUtils::EngineMode::Compiler, TestUtils::EngineMode::Interpreter})
    {
        const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
        TestUtils::TestableRowHeap heap{
            fieldTypes, *bufferManager, mode, 3, 32, makeKeySequenceComparator(keyField, fieldTypes[0], sequenceField, false)};

        /// Insert long strings first so compaction grows child 0, then replace them with short/empty/NULL keys so compaction shrinks it.
        const std::vector<TestUtils::AnyVec> rows{
            {std::optional<std::string>{std::string(80, 'z')}, uint64_t{0}, std::string(80, 'Z')},
            {std::optional<std::string>{std::string(80, 'y')}, uint64_t{1}, std::string(80, 'Y')},
            {std::optional<std::string>{std::string(80, 'x')}, uint64_t{2}, std::string(80, 'X')},
            {std::optional<std::string>{"banana"}, uint64_t{3}, std::string{"b"}},
            {std::optional<std::string>{}, uint64_t{4}, std::string{"null-key"}},
            {std::optional<std::string>{""}, uint64_t{5}, std::string{"empty-key"}},
            {std::optional<std::string>{"apple"}, uint64_t{6}, std::string{"a"}},
        };
        for (const auto& row : rows)
        {
            heap.insert(row);
        }

        ASSERT_EQ(heap.size(), 3);
        EXPECT_EQ(heap.buffer().getNumberOfChildBuffers(), 1);
        EXPECT_LE(heap.raw().getVarSizedBytesUsed(), heap.raw().getVarSizedCapacity());

        heap.sortRows();
        const auto actual = heap.toVector();
        ASSERT_EQ(actual.size(), 3);
        /// Ascending (NULL < "" < "apple"): rows[4], rows[5], rows[6].
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[0], rows[4], fieldTypes));
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[1], rows[5], fieldTypes));
        EXPECT_TRUE(TestUtils::anyVecsEqual(actual[2], rows[6], fieldTypes));
    }
}

TEST(RowHeapTest, EmptyAndSingleElementHeap)
{
    ensureLoggingSetup();
    const std::vector<DataType> fieldTypes{
        DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE},
        DataType{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE},
        DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE},
    };
    const auto schema = TestUtils::createSchemaFromDataTypes(fieldTypes);
    const auto keyField = schema.begin()->getFullyQualifiedName();
    const auto sequenceField = std::next(schema.begin())->getFullyQualifiedName();

    for (const auto mode : {TestUtils::EngineMode::Compiler, TestUtils::EngineMode::Interpreter})
    {
        const auto bufferManager = TestUtils::createBufferManager(4096, 1024);
        TestUtils::TestableRowHeap heap{
            fieldTypes, *bufferManager, mode, 1, 16, makeKeySequenceComparator(keyField, fieldTypes[0], sequenceField, true)};

        /// Empty heap: sortRows and toVector work cleanly.
        EXPECT_EQ(heap.size(), 0);
        heap.sortRows();
        EXPECT_TRUE(heap.toVector().empty());

        /// Single-element heap (LIMIT 1): keeps only the highest key.
        const TestUtils::AnyVec first{int64_t{10}, uint64_t{0}, std::string{"ten"}};
        const TestUtils::AnyVec best{int64_t{99}, uint64_t{1}, std::string{"ninety-nine-winner"}};
        const TestUtils::AnyVec worse{int64_t{42}, uint64_t{2}, std::string{"forty-two"}};
        heap.insert(first);
        heap.insert(best);
        heap.insert(worse);

        ASSERT_EQ(heap.size(), 1);
        heap.sortRows();
        EXPECT_TRUE(TestUtils::anyVecsEqual(heap.readAt(0), best, fieldTypes));
    }
}

/// One RC_GTEST_PROP per backend so a failure on one doesn't mask the other and shrinking runs independently.
RC_GTEST_PROP(RowHeapPropertyTest, keepsTopRowsForRandomSchemasCompiler, ())
{
    ensureLoggingSetup();
    keepsTopRowsForRandomSchemasProperty(TestUtils::EngineMode::Compiler);
}

RC_GTEST_PROP(RowHeapPropertyTest, keepsTopRowsForRandomSchemasInterpreter, ())
{
    ensureLoggingSetup();
    keepsTopRowsForRandomSchemasProperty(TestUtils::EngineMode::Interpreter);
}

}
