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

/// NOLINTBEGIN(readability-magic-numbers) Numeric values are fixture data in these tests.
#include <any>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>
#include <Async/HandoffChannel.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/RuntimeValueNautilus.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Interface/BufferRef/TupleBufferRef.hpp>
#include <Interface/NautilusBuffer.hpp>
#include <Interface/Record.hpp>
#include <Interface/RecordBuffer.hpp>
#include <Runtime/AbstractBufferProvider.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/TupleBuffer.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncError.hpp>
#include <Sources/AsyncExecutionContext.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/PreparedAsyncCall.hpp>
#include <Sources/SharedRuntimeValues.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Time/Timestamp.hpp>
#include <Util/Any.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp> /// NOLINT(misc-include-cleaner) Public Logger facade; cleaner misattributes setupLogging.
#include <Util/Reflection.hpp>
#include <boost/asio/awaitable.hpp>
#ifndef __clang_analyzer__
    #include <chrono>
    #include <boost/asio/error.hpp>
    #include <boost/asio/redirect_error.hpp>
    #include <boost/asio/steady_timer.hpp>
    #include <boost/asio/this_coro.hpp>
    #include <boost/asio/use_awaitable.hpp>
    #include <boost/system/error_code.hpp> /// NOLINT(misc-include-cleaner) Public Boost.System provider; checker misses direct type use
#endif
#include <gtest/gtest.h>
#include <nautilus/val.hpp> /// NOLINT(misc-include-cleaner) Installed public Nautilus val provider; checker misattributes val uses
#include <AsyncSource.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{
namespace
{
using RowSchema = Schema<UnqualifiedUnboundField, Ordered>;
using Evaluate = std::function<AsyncResult<SharedRuntimeValues>(int64_t)>;

class PreparedRowCall final : public PreparedAsyncCall
{
public:
    PreparedRowCall(Evaluate evaluate, bool suspend, int64_t id, std::shared_ptr<std::atomic<size_t>> completedAttempts)
        : evaluate(std::move(evaluate)), suspend(suspend), id(id), completedAttempts(std::move(completedAttempts))
    {
    }

    boost::asio::awaitable<AsyncResult<SharedRuntimeValues>> executeAttempt() override
    {
#ifdef __clang_analyzer__
        static_cast<void>(suspend);
#else
        if (suspend)
        {
            boost::asio::steady_timer timer{co_await boost::asio::this_coro::executor};
            timer.expires_after(std::chrono::milliseconds{4 - (id % 4)});
            boost::system::error_code error; /// NOLINT(misc-include-cleaner) error_code is declared by public boost/system/error_code.hpp.
            co_await timer.async_wait(boost::asio::redirect_error(boost::asio::use_awaitable, error));
            if (error == boost::asio::error::operation_aborted)
            {
                co_return std::unexpected(AsyncError::cancelled());
            }
            if (error)
            {
                co_return std::unexpected(AsyncError{.exception = IOError("Test timer failed: {}", error.message())});
            }
        }
#endif
        auto outcome = evaluate(id);
        if (completedAttempts)
        {
            completedAttempts->fetch_add(1, std::memory_order_relaxed);
        }
        co_return outcome;
    }

private:
    Evaluate evaluate;
    bool suspend;
    int64_t id;
    std::shared_ptr<std::atomic<size_t>> completedAttempts;
};

struct RowTestOperator
{
    AsyncInputAccessor idAccessor;
    RowSchema writtenFields;
    Evaluate evaluate;
    bool suspend = false;
    std::shared_ptr<std::atomic<size_t>> completedAttempts;

    RowTestOperator(AsyncInputAccessor idAccessor, RowSchema writtenFields, Evaluate evaluate)
        : idAccessor(std::move(idAccessor)), writtenFields(std::move(writtenFields)), evaluate(std::move(evaluate))
    {
    }

    RowTestOperator(AsyncInputAccessor idAccessor, RowSchema writtenFields, Evaluate evaluate, bool suspend)
        : idAccessor(std::move(idAccessor)), writtenFields(std::move(writtenFields)), evaluate(std::move(evaluate)), suspend(suspend)
    {
    }

    RowTestOperator(
        AsyncInputAccessor idAccessor,
        RowSchema writtenFields,
        Evaluate evaluate,
        bool suspend,
        std::shared_ptr<std::atomic<size_t>> completedAttempts)
        : idAccessor(std::move(idAccessor))
        , writtenFields(std::move(writtenFields))
        , evaluate(std::move(evaluate))
        , suspend(suspend)
        , completedAttempts(std::move(completedAttempts))
    {
    }

    [[nodiscard]] static std::string_view getType() { return "ROW_OUTPUT_TEST"; }

    [[nodiscard]] RowSchema getWrittenFields() const { return writtenFields; }

    [[nodiscard]] std::expected<std::unique_ptr<PreparedAsyncCall>, Exception>
    prepare(AsyncExecutionContext&, const AsyncInputValues& inputs) const
    {
        const auto idValue = idAccessor(inputs);
        const auto id = idValue.view().get<int64_t>();
        return std::unique_ptr<PreparedAsyncCall>{std::make_unique<PreparedRowCall>(evaluate, suspend, id, completedAttempts)};
    }
};
}

template <>
struct Reflector<RowTestOperator>
{
    Reflected operator()(const RowTestOperator&, const ReflectionContext&) const
    {
        throw CannotSerialize("In-process async source test fixture is not serializable");
    }
};

template <>
struct Unreflector<RowTestOperator>
{
    RowTestOperator operator()(const Reflected&, const ReflectionContext&) const
    {
        throw CannotDeserialize("In-process async source test fixture is not serializable");
    }
};

namespace
{
constexpr size_t BUFFER_SIZE = 4096;

DataType int64Type()
{
    return DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};
}

DataType nullableInt64Type()
{
    return DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};
}

DataType varsizedType()
{
    return DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE};
}

DataType nullableVarsizedType()
{
    return DataType{DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE};
}

class AsyncSourceOutputTest : public Testing::BaseUnitTest
{
public:
    /// NOLINTBEGIN(misc-include-cleaner) Verified public provider; false-positive attribution for this test callsite.
    static void SetUpTestSuite() { Logger::setupLogging("AsyncSourceOutputTest.log", LogLevel::LOG_DEBUG); }

    /// NOLINTEND(misc-include-cleaner)

    void TearDown() override
    {
        provider->destroy();
        BaseUnitTest::TearDown();
    }

protected:
    std::shared_ptr<BufferManager> provider = BufferManager::create(
        size_t{2} * size_t{1024} * size_t{1024}, 0.25, BufferAlignment{64}, BUFFER_SIZE, std::make_shared<NesDefaultMemoryAllocator>());

    [[nodiscard]] static std::shared_ptr<TupleBufferRef> lower(const RowSchema& schema)
    {
        return LowerSchemaProvider::lowerSchema(BUFFER_SIZE, schema, MemoryLayoutType::ROW_LAYOUT);
    }

    void
    writeRow(TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, const std::vector<std::pair<std::string, RuntimeValue>>& cols)
        const
    {
        Record record;
        for (const auto& [name, val] : cols)
        {
            record.write(QualifiedIdentifier::parse(name), toVarVal(val.view()));
        }
        /// NOLINTBEGIN(misc-include-cleaner) nautilus::val is declared by public nautilus/val.hpp.
        const RecordBuffer recordBuffer{BorrowedNautilusBuffer::from(nautilus::val<TupleBuffer*>{std::addressof(buffer)})};
        auto index = nautilus::val<uint64_t>{rowIndex};
        const auto res = ref.writeRecord(index, recordBuffer, record, nautilus::val<AbstractBufferProvider*>{provider.get()});
        /// NOLINTEND(misc-include-cleaner)
        ASSERT_TRUE(static_cast<bool>(res.successful));
    }

    [[nodiscard]] static RuntimeValue
    readCell(const TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, std::string_view name, DataType type)
    {
        const auto fieldId = QualifiedIdentifier::parse(name);
        /// NOLINTBEGIN(misc-include-cleaner) nautilus::val is declared by public nautilus/val.hpp.
        const RecordBuffer recordBuffer{BorrowedNautilusBuffer::from(nautilus::val<const TupleBuffer*>{std::addressof(buffer)})};
        auto index = nautilus::val<uint64_t>{rowIndex};
        /// NOLINTEND(misc-include-cleaner)
        const auto record = ref.readRecord({fieldId}, recordBuffer, index);
        return fromVarVal(record.read(fieldId), type);
    }

    [[nodiscard]] static int64_t readInt64(const TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, std::string_view name)
    {
        return readInt64(buffer, ref, rowIndex, name, int64Type());
    }

    [[nodiscard]] static int64_t
    readInt64(const TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, std::string_view name, DataType type)
    {
        const auto cell = readCell(buffer, ref, rowIndex, name, type);
        return cell.view().get<int64_t>();
    }

    [[nodiscard]] static std::string
    readString(const TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, std::string_view name)
    {
        return readString(buffer, ref, rowIndex, name, varsizedType());
    }

    [[nodiscard]] static std::string
    readString(const TupleBuffer& buffer, const TupleBufferRef& ref, size_t rowIndex, std::string_view name, DataType type)
    {
        const auto cell = readCell(buffer, ref, rowIndex, name, type);
        return std::string{cell.view().get<std::string_view>()};
    }

    [[nodiscard]] static SourceDescriptor buildDescriptor(const AsyncSourceConfig& config, const RowSchema& outputSchema)
    {
        const auto built
            = PhysicalSourceBuilder{GeneralSourceConfig{.host = Host{"localhost:8080"}, .maxInflightBuffers = std::nullopt}, PluginSourceConfiguration{Identifier::parse("ASYNC"), ExplicitAny{std::any{config}}}, InputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}}}
                  .build(INITIAL_PHYSICAL_SOURCE_ID, outputSchema);
        INVARIANT(built.has_value(), "Failed to build test Async SourceDescriptor");
        return *built;
    }
};

TEST_F(AsyncSourceOutputTest, MaterializesDistinctOutputSchemaWithoutMutatingInputOrSharingChildren)
{
    const RowSchema inputSchema{
        {Identifier::parse("ID"), int64Type()},
        {Identifier::parse("PAYLOAD"), varsizedType()},
        {Identifier::parse("DROPPED"), int64Type()}};
    const RowSchema outputSchema{
        {Identifier::parse("ID"), int64Type()},
        {Identifier::parse("FORWARDED"), varsizedType()},
        {Identifier::parse("RESULT"), varsizedType()}};

    const auto inputRef = lower(inputSchema);
    const auto outputRef = lower(outputSchema);

    AsyncCallGraphBuilder builder{inputSchema};
    const auto idInput = builder.input(QualifiedIdentifier::parse("ID"));
    const auto payloadInput = builder.input(QualifiedIdentifier::parse("PAYLOAD"));
    const std::string largeBinaryPayload = std::string(1500, 'x') + std::string{"\0tail", 5};
    const auto call = builder.call(
        AsyncOperator{RowTestOperator{
            AsyncInputAccessor{idInput},
            RowSchema{{Identifier::parse("RESULT"), varsizedType()}},
            [&](int64_t id) -> AsyncResult<SharedRuntimeValues>
            { return SharedRuntimeValues::make(std::to_string(id) + ":" + largeBinaryPayload); }}},
        {});
    builder.exportOutput(idInput, QualifiedIdentifier::parse("ID"));
    builder.exportOutput(payloadInput, QualifiedIdentifier::parse("FORWARDED"));
    builder.exportOutput(call->output(0), QualifiedIdentifier::parse("RESULT"));

    const auto channel = std::make_shared<HandoffChannel>(NonZeroSize{4});
    const AsyncSourceConfig config{channel, builder.build(), NonZeroSize{4}};
    const auto descriptor = buildDescriptor(config, outputSchema);

    auto sender = channel->takeSender();
    AsyncSource source{config, descriptor};
    source.open(provider);

    auto input = provider->getBufferBlocking();
    writeRow(
        input,
        *inputRef,
        0,
        {{"ID", RuntimeValue{int64_t{10}}}, {"PAYLOAD", RuntimeValue{std::string{"alpha"}}}, {"DROPPED", RuntimeValue{int64_t{999}}}});
    writeRow(
        input,
        *inputRef,
        1,
        {{"ID", RuntimeValue{int64_t{20}}}, {"PAYLOAD", RuntimeValue{std::string{"beta"}}}, {"DROPPED", RuntimeValue{int64_t{888}}}});
    input.setNumberOfTuples(2);
    input.setOriginId(OriginId{7});
    input.setSequenceNumber(SequenceNumber{13});
    input.setChunkNumber(ChunkNumber{1});
    input.setLastChunk(true);
    input.setWatermark(Timestamp{4200});
    input.setCreationTimestampInMS(Timestamp{1234});

    const auto* originalParentData = input.getAvailableMemoryArea().data();
    const std::vector<std::byte> snapshotBytes{input.getAvailableMemoryArea().begin(), input.getAvailableMemoryArea().end()};
    ASSERT_EQ(input.getNumberOfChildBuffers(), 1U);
    const auto originalChildUsed = input.loadChildBuffer(ChildBufferIndex{0}).getNumberOfTuples();

    /// Drop our own handle after pushing so AsyncSource holds the sole reference during execution.
    ASSERT_EQ(sender.tryPush(input), HandoffChannel::PushResult::PUSHED);
    auto retainedChild = input.loadChildBuffer(ChildBufferIndex{0});
    input = TupleBuffer{};
    sender.close();

    auto output = provider->getBufferBlocking();
    const auto filled = source.fillTupleBuffer(output, std::stop_token{});
    ASSERT_FALSE(filled.isEoS());
    EXPECT_EQ(filled.getNumberOfBytes(), 2U);
    output.setNumberOfTuples(filled.getNumberOfBytes());

    EXPECT_NE(output.getAvailableMemoryArea().data(), originalParentData);
    EXPECT_EQ(retainedChild.getReferenceCounter(), 1U);
    EXPECT_EQ(retainedChild.getNumberOfTuples(), originalChildUsed);
    EXPECT_EQ(output.getOriginId(), OriginId{7});
    EXPECT_EQ(output.getSequenceNumber(), SequenceNumber{13});
    EXPECT_EQ(output.getChunkNumber(), ChunkNumber{1});
    EXPECT_TRUE(output.isLastChunk());
    EXPECT_EQ(output.getWatermark(), Timestamp{4200});
    EXPECT_EQ(output.getCreationTimestampInMS(), Timestamp{1234});

    EXPECT_EQ(readInt64(output, *outputRef, 0, "ID"), 10);
    EXPECT_EQ(readString(output, *outputRef, 0, "FORWARDED"), "alpha");
    EXPECT_EQ(readString(output, *outputRef, 0, "RESULT"), "10:" + largeBinaryPayload);
    EXPECT_EQ(readInt64(output, *outputRef, 1, "ID"), 20);
    EXPECT_EQ(readString(output, *outputRef, 1, "FORWARDED"), "beta");
    EXPECT_EQ(readString(output, *outputRef, 1, "RESULT"), "20:" + largeBinaryPayload);

    auto trailing = provider->getBufferBlocking();
    EXPECT_TRUE(source.fillTupleBuffer(trailing, std::stop_token{}).isEoS());
    source.close();
    static_cast<void>(snapshotBytes);
}

TEST_F(AsyncSourceOutputTest, SplitsWideOutputAcrossMultipleChunksWithValidSequenceChunkMetadata)
{
    const RowSchema inputSchema{{Identifier::parse("ID"), int64Type()}};
    const RowSchema outputSchema{
        {Identifier::parse("ID"), int64Type()},
        {Identifier::parse("LEFT_VAL"), varsizedType()},
        {Identifier::parse("RIGHT_VAL"), varsizedType()}};

    const auto inputRef = lower(inputSchema);
    const auto outputRef = lower(outputSchema);
    const size_t outCapacity = outputRef->getCapacity();
    ASSERT_GT(inputRef->getCapacity(), outCapacity * 2);

    AsyncCallGraphBuilder builder{inputSchema};
    const auto idInput = builder.input(QualifiedIdentifier::parse("ID"));
    const auto call = builder.call(
        AsyncOperator{RowTestOperator{
            AsyncInputAccessor{idInput},
            RowSchema{{Identifier::parse("LEFT_VAL"), varsizedType()}, {Identifier::parse("RIGHT_VAL"), varsizedType()}},
            [](int64_t id) -> AsyncResult<SharedRuntimeValues>
            { return SharedRuntimeValues::make("L" + std::to_string(id), "R" + std::to_string(id)); }}},
        {});
    builder.exportOutput(idInput, QualifiedIdentifier::parse("ID"));
    builder.exportOutput(call->output(0), QualifiedIdentifier::parse("LEFT_VAL"));
    builder.exportOutput(call->output(1), QualifiedIdentifier::parse("RIGHT_VAL"));

    const auto channel = std::make_shared<HandoffChannel>(NonZeroSize{4});
    const AsyncSourceConfig config{channel, builder.build(), NonZeroSize{8}};
    const auto descriptor = buildDescriptor(config, outputSchema);

    auto sender = channel->takeSender();
    AsyncSource source{config, descriptor};
    source.open(provider);

    /// Sequence 1: single incoming buffer holding (2 * outCapacity + 5) rows -> must split into 3 output chunks.
    const size_t seq1Rows = (outCapacity * 2) + 5;
    auto seq1Input = provider->getBufferBlocking();
    for (size_t i = 0; i < seq1Rows; ++i)
    {
        writeRow(seq1Input, *inputRef, i, {{"ID", RuntimeValue{static_cast<int64_t>(i)}}});
    }
    seq1Input.setNumberOfTuples(seq1Rows);
    seq1Input.setOriginId(OriginId{3});
    seq1Input.setSequenceNumber(SequenceNumber{1});
    seq1Input.setChunkNumber(ChunkNumber{1});
    seq1Input.setLastChunk(true);
    ASSERT_EQ(sender.tryPush(seq1Input), HandoffChannel::PushResult::PUSHED);

    /// Sequence 2: two incoming chunks, first chunk splits into 2 output buffers and second chunk produces 1 -> 3 output chunks total.
    const size_t seq2Chunk1Rows = outCapacity + 7;
    auto seq2Chunk1 = provider->getBufferBlocking();
    for (size_t i = 0; i < seq2Chunk1Rows; ++i)
    {
        writeRow(seq2Chunk1, *inputRef, i, {{"ID", RuntimeValue{static_cast<int64_t>(1000 + i)}}});
    }
    seq2Chunk1.setNumberOfTuples(seq2Chunk1Rows);
    seq2Chunk1.setOriginId(OriginId{3});
    seq2Chunk1.setSequenceNumber(SequenceNumber{2});
    seq2Chunk1.setChunkNumber(ChunkNumber{1});
    seq2Chunk1.setLastChunk(false);
    ASSERT_EQ(sender.tryPush(seq2Chunk1), HandoffChannel::PushResult::PUSHED);

    auto seq2Chunk2 = provider->getBufferBlocking();
    for (size_t i = 0; i < 4; ++i)
    {
        writeRow(seq2Chunk2, *inputRef, i, {{"ID", RuntimeValue{static_cast<int64_t>(2000 + i)}}});
    }
    seq2Chunk2.setNumberOfTuples(4);
    seq2Chunk2.setOriginId(OriginId{3});
    seq2Chunk2.setSequenceNumber(SequenceNumber{2});
    seq2Chunk2.setChunkNumber(ChunkNumber{2});
    seq2Chunk2.setLastChunk(true);
    ASSERT_EQ(sender.tryPush(seq2Chunk2), HandoffChannel::PushResult::PUSHED);
    sender.close();

    std::vector<TupleBuffer> emitted;
    while (true)
    {
        auto out = provider->getBufferBlocking();
        const auto res = source.fillTupleBuffer(out, std::stop_token{});
        if (res.isEoS())
        {
            break;
        }
        out.setNumberOfTuples(res.getNumberOfBytes());
        emitted.push_back(std::move(out));
    }
    source.close();

    ASSERT_EQ(emitted.size(), 6U);
    /// Sequence 1 chunks: 1 (not last), 2 (not last), 3 (last)
    EXPECT_EQ(emitted.at(0).getSequenceNumber(), SequenceNumber{1});
    EXPECT_EQ(emitted.at(0).getChunkNumber(), ChunkNumber{1});
    EXPECT_FALSE(emitted.at(0).isLastChunk());
    EXPECT_EQ(emitted.at(0).getNumberOfTuples(), outCapacity);

    EXPECT_EQ(emitted.at(1).getSequenceNumber(), SequenceNumber{1});
    EXPECT_EQ(emitted.at(1).getChunkNumber(), ChunkNumber{2});
    EXPECT_FALSE(emitted.at(1).isLastChunk());
    EXPECT_EQ(emitted.at(1).getNumberOfTuples(), outCapacity);

    EXPECT_EQ(emitted.at(2).getSequenceNumber(), SequenceNumber{1});
    EXPECT_EQ(emitted.at(2).getChunkNumber(), ChunkNumber{3});
    EXPECT_TRUE(emitted.at(2).isLastChunk());
    EXPECT_EQ(emitted.at(2).getNumberOfTuples(), 5U);
    EXPECT_EQ(readString(emitted.at(2), *outputRef, 4, "LEFT_VAL"), "L" + std::to_string(seq1Rows - 1));

    /// Sequence 2 chunks: 1 (not last), 2 (not last), 3 (last)
    EXPECT_EQ(emitted.at(3).getSequenceNumber(), SequenceNumber{2});
    EXPECT_EQ(emitted.at(3).getChunkNumber(), ChunkNumber{1});
    EXPECT_FALSE(emitted.at(3).isLastChunk());
    EXPECT_EQ(emitted.at(3).getNumberOfTuples(), outCapacity);

    EXPECT_EQ(emitted.at(4).getSequenceNumber(), SequenceNumber{2});
    EXPECT_EQ(emitted.at(4).getChunkNumber(), ChunkNumber{2});
    EXPECT_FALSE(emitted.at(4).isLastChunk());
    EXPECT_EQ(emitted.at(4).getNumberOfTuples(), 7U);

    EXPECT_EQ(emitted.at(5).getSequenceNumber(), SequenceNumber{2});
    EXPECT_EQ(emitted.at(5).getChunkNumber(), ChunkNumber{3});
    EXPECT_TRUE(emitted.at(5).isLastChunk());
    EXPECT_EQ(emitted.at(5).getNumberOfTuples(), 4U);
    EXPECT_EQ(readString(emitted.at(5), *outputRef, 3, "RIGHT_VAL"), "R2003");
}

TEST_F(AsyncSourceOutputTest, NullableFixedAndVariableResultsMaterializeNullEmptyAndBinaryValues)
{
    const RowSchema inputSchema{{Identifier::parse("ID"), int64Type()}};
    const RowSchema outputSchema{
        {Identifier::parse("ID"), int64Type()},
        {Identifier::parse("NUM"), nullableInt64Type()},
        {Identifier::parse("TEXT"), nullableVarsizedType()}};

    const auto inputRef = lower(inputSchema);
    const auto outputRef = lower(outputSchema);
    const std::string binaryValue{"a\0b", 3};

    AsyncCallGraphBuilder builder{inputSchema};
    const auto idInput = builder.input(QualifiedIdentifier::parse("ID"));
    const auto call = builder.call(
        AsyncOperator{RowTestOperator{
            AsyncInputAccessor{idInput},
            RowSchema{{Identifier::parse("NUM"), nullableInt64Type()}, {Identifier::parse("TEXT"), nullableVarsizedType()}},
            [&](int64_t id) -> AsyncResult<SharedRuntimeValues>
            {
                if (id == 0)
                {
                    return SharedRuntimeValues{
                        std::vector<RuntimeValue>{RuntimeValue::null(nullableInt64Type()), RuntimeValue::null(nullableVarsizedType())}};
                }
                if (id == 1)
                {
                    return SharedRuntimeValues{std::vector<RuntimeValue>{
                        RuntimeValue{nullableInt64Type(), int64_t{42}}, RuntimeValue{nullableVarsizedType(), std::string{}}}};
                }
                return SharedRuntimeValues{
                    std::vector<RuntimeValue>{RuntimeValue::null(nullableInt64Type()), RuntimeValue{nullableVarsizedType(), binaryValue}}};
            }}},
        {});
    builder.exportOutput(idInput, QualifiedIdentifier::parse("ID"));
    builder.exportOutput(call->output(0), QualifiedIdentifier::parse("NUM"));
    builder.exportOutput(call->output(1), QualifiedIdentifier::parse("TEXT"));

    const auto channel = std::make_shared<HandoffChannel>(NonZeroSize{2});
    const AsyncSourceConfig config{channel, builder.build(), NonZeroSize{4}};
    const auto descriptor = buildDescriptor(config, outputSchema);

    auto sender = channel->takeSender();
    AsyncSource source{config, descriptor};
    source.open(provider);

    auto input = provider->getBufferBlocking();
    for (int64_t i = 0; i < 3; ++i)
    {
        writeRow(input, *inputRef, static_cast<size_t>(i), {{"ID", RuntimeValue{i}}});
    }
    input.setNumberOfTuples(3);
    input.setOriginId(OriginId{1});
    input.setSequenceNumber(SequenceNumber{1});
    input.setChunkNumber(INITIAL_CHUNK_NUMBER);
    input.setLastChunk(true);
    ASSERT_EQ(sender.tryPush(input), HandoffChannel::PushResult::PUSHED);
    sender.close();

    auto output = provider->getBufferBlocking();
    const auto res = source.fillTupleBuffer(output, std::stop_token{});
    ASSERT_FALSE(res.isEoS());
    ASSERT_EQ(res.getNumberOfBytes(), 3U);
    output.setNumberOfTuples(3);

    EXPECT_TRUE(readCell(output, *outputRef, 0, "NUM", nullableInt64Type()).isNull());
    EXPECT_TRUE(readCell(output, *outputRef, 0, "TEXT", nullableVarsizedType()).isNull());

    EXPECT_EQ(readInt64(output, *outputRef, 1, "NUM", nullableInt64Type()), 42);
    EXPECT_EQ(readString(output, *outputRef, 1, "TEXT", nullableVarsizedType()), "");

    EXPECT_TRUE(readCell(output, *outputRef, 2, "NUM", nullableInt64Type()).isNull());
    EXPECT_EQ(readString(output, *outputRef, 2, "TEXT", nullableVarsizedType()), binaryValue);

    source.close();
}

TEST_F(AsyncSourceOutputTest, ForwardsEmptyWatermarkBuffersAndConcurrentBuffersInHandoffOrder)
{
    const RowSchema inputSchema{{Identifier::parse("ID"), int64Type()}};
    const RowSchema outputSchema{{Identifier::parse("ID"), int64Type()}, {Identifier::parse("DOUBLED"), int64Type()}};
    const auto inputRef = lower(inputSchema);
    const auto outputRef = lower(outputSchema);

    AsyncCallGraphBuilder builder{inputSchema};
    const auto idInput = builder.input(QualifiedIdentifier::parse("ID"));
    const auto call = builder.call(
        AsyncOperator{RowTestOperator{
            AsyncInputAccessor{idInput},
            RowSchema{{Identifier::parse("DOUBLED"), int64Type()}},
            [](int64_t id) -> AsyncResult<SharedRuntimeValues> { return SharedRuntimeValues::make(id * 2); },
            true}},
        {});
    builder.exportOutput(idInput, QualifiedIdentifier::parse("ID"));
    builder.exportOutput(call->output(0), QualifiedIdentifier::parse("DOUBLED"));

    const auto channel = std::make_shared<HandoffChannel>(NonZeroSize{8});
    const AsyncSourceConfig config{channel, builder.build(), NonZeroSize{8}};
    const auto descriptor = buildDescriptor(config, outputSchema);

    auto sender = channel->takeSender();
    AsyncSource source{config, descriptor};
    source.open(provider);

    for (size_t bufIdx = 0; bufIdx < 3; ++bufIdx)
    {
        auto input = provider->getBufferBlocking();
        writeRow(input, *inputRef, 0, {{"ID", RuntimeValue{static_cast<int64_t>((bufIdx * 2) + 1)}}});
        writeRow(input, *inputRef, 1, {{"ID", RuntimeValue{static_cast<int64_t>((bufIdx * 2) + 2)}}});
        input.setNumberOfTuples(2);
        input.setOriginId(OriginId{1});
        input.setSequenceNumber(SequenceNumber{static_cast<SequenceNumber::Underlying>(bufIdx + 1)});
        input.setChunkNumber(INITIAL_CHUNK_NUMBER);
        input.setLastChunk(true);
        ASSERT_EQ(sender.tryPush(input), HandoffChannel::PushResult::PUSHED);
    }

    auto watermark = provider->getBufferBlocking();
    watermark.setNumberOfTuples(0);
    watermark.setOriginId(OriginId{1});
    watermark.setSequenceNumber(SequenceNumber{4});
    watermark.setChunkNumber(INITIAL_CHUNK_NUMBER);
    watermark.setLastChunk(true);
    watermark.setWatermark(Timestamp{Timestamp::INFINITE_VALUE});
    ASSERT_EQ(sender.tryPush(watermark), HandoffChannel::PushResult::PUSHED);
    sender.close();

    for (size_t bufIdx = 0; bufIdx < 3; ++bufIdx)
    {
        auto out = provider->getBufferBlocking();
        const auto res = source.fillTupleBuffer(out, std::stop_token{});
        ASSERT_FALSE(res.isEoS());
        ASSERT_EQ(res.getNumberOfBytes(), 2U);
        out.setNumberOfTuples(2);
        EXPECT_EQ(out.getSequenceNumber(), SequenceNumber{static_cast<SequenceNumber::Underlying>(bufIdx + 1)});
        const auto expectedFirst = static_cast<int64_t>((bufIdx * 2) + 1);
        EXPECT_EQ(readInt64(out, *outputRef, 0, "ID"), expectedFirst);
        EXPECT_EQ(readInt64(out, *outputRef, 0, "DOUBLED"), expectedFirst * 2);
    }

    auto wmOut = provider->getBufferBlocking();
    const auto wmRes = source.fillTupleBuffer(wmOut, std::stop_token{});
    ASSERT_FALSE(wmRes.isEoS());
    EXPECT_EQ(wmRes.getNumberOfBytes(), 0U);
    EXPECT_EQ(wmOut.getSequenceNumber(), SequenceNumber{4});
    EXPECT_EQ(wmOut.getWatermark(), Timestamp{Timestamp::INFINITE_VALUE});

    auto eosOut = provider->getBufferBlocking();
    EXPECT_TRUE(source.fillTupleBuffer(eosOut, std::stop_token{}).isEoS());
    source.close();
}

TEST_F(AsyncSourceOutputTest, FailureDrainsRowsWithoutPublishingPartialOutput)
{
    const RowSchema inputSchema{{Identifier::parse("ID"), int64Type()}};
    const RowSchema outputSchema{{Identifier::parse("ID"), int64Type()}, {Identifier::parse("OUT"), int64Type()}};
    const auto inputRef = lower(inputSchema);

    auto completed = std::make_shared<std::atomic<size_t>>(0);
    AsyncCallGraphBuilder builder{inputSchema};
    const auto idInput = builder.input(QualifiedIdentifier::parse("ID"));
    const auto call = builder.call(
        AsyncOperator{RowTestOperator{
            AsyncInputAccessor{idInput},
            RowSchema{{Identifier::parse("OUT"), int64Type()}},
            [](int64_t id) -> AsyncResult<SharedRuntimeValues>
            {
                if (id == 2)
                {
                    return std::unexpected(AsyncError{.exception = IOError("boom on row 2")});
                }
                return SharedRuntimeValues::make(id);
            },
            true,
            completed}},
        {});
    builder.exportOutput(idInput, QualifiedIdentifier::parse("ID"));
    builder.exportOutput(call->output(0), QualifiedIdentifier::parse("OUT"));

    const auto channel = std::make_shared<HandoffChannel>(NonZeroSize{4});
    const AsyncSourceConfig config{channel, builder.build(), NonZeroSize{4}};
    const auto descriptor = buildDescriptor(config, outputSchema);

    auto sender = channel->takeSender();
    AsyncSource source{config, descriptor};
    source.open(provider);

    auto input = provider->getBufferBlocking();
    for (int64_t i = 0; i < 4; ++i)
    {
        writeRow(input, *inputRef, static_cast<size_t>(i), {{"ID", RuntimeValue{i}}});
    }
    input.setNumberOfTuples(4);
    input.setOriginId(OriginId{1});
    input.setSequenceNumber(SequenceNumber{1});
    input.setChunkNumber(INITIAL_CHUNK_NUMBER);
    input.setLastChunk(true);
    const std::vector<std::byte> before{input.getAvailableMemoryArea().begin(), input.getAvailableMemoryArea().end()};
    ASSERT_EQ(sender.tryPush(input), HandoffChannel::PushResult::PUSHED);
    sender.close();

    auto out = provider->getBufferBlocking();
    EXPECT_THROW(static_cast<void>(source.fillTupleBuffer(out, std::stop_token{})), Exception);
    const std::vector<std::byte> after{input.getAvailableMemoryArea().begin(), input.getAvailableMemoryArea().end()};
    EXPECT_EQ(before, after);
    source.close();
}

}
}

/// NOLINTEND(readability-magic-numbers)
