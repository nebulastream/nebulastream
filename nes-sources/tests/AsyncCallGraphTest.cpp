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
#include <algorithm>
#include <array>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>
#include <Async/HandoffChannel.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncOperator.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Util/Reflection.hpp>
#include <gtest/gtest.h>
#include <rfl/Generic.hpp>
#include <rfl/json/read.hpp>
#include <rfl/json/write.hpp>
#include <AsyncTestOperator.hpp>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const DataType INTEGER{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};
const DataType UNSIGNED{DataType::Type::UINT64, DataType::NULLABLE::NOT_NULLABLE};
/// NOLINTEND(bugprone-throwing-static-initialization)

using AsyncTestArgument = std::variant<RuntimeValue, InputFieldReference, AsyncResultReference>;

AsyncCall::Ptr makeCall(AsyncCallGraphBuilder& builder, AsyncOperator op, std::vector<AsyncTestArgument> arguments)
{
    std::vector<AsyncInputAccessor> accessors;
    std::vector<AsyncCall::Ptr> dependencies;
    for (auto& argument : arguments)
    {
        auto accessor
            = std::visit([](auto&& value) { return AsyncInputAccessor{std::forward<decltype(value)>(value)}; }, std::move(argument));
        if (auto producer = accessor.getProducer(); producer && std::ranges::find(dependencies, producer) == dependencies.end())
        {
            dependencies.push_back(std::move(producer));
        }
        accessors.push_back(std::move(accessor));
    }
    const auto config = op.getAs<AsyncTestOperatorConfig>();
    auto configured = makeAsyncTestOperator(config->label, config->resultTypes, config->marker, std::move(accessors));
    return builder.call(std::move(configured), std::move(dependencies));
}

AsyncCall::Ptr
makeCall(AsyncCallGraphBuilder& builder, std::string label, std::vector<AsyncTestArgument> arguments, std::vector<DataType> resultTypes)
{
    return makeCall(builder, makeAsyncTestOperator(std::move(label), std::move(resultTypes)), std::move(arguments));
}

AsyncCallGraph diamond()
{
    AsyncCallGraphBuilder builder{{}};
    const auto producer = makeCall(builder, makeAsyncTestOperator("Producer", {INTEGER, UNSIGNED}, 918), {RuntimeValue{int64_t{42}}});
    const auto left = makeCall(builder, "Left", {producer->output(0)}, {INTEGER});
    const auto right = makeCall(builder, "Right", {producer->output(1)}, {UNSIGNED});
    builder.exportOutput(left->output(0), QualifiedIdentifier::parse("LEFT"));
    builder.exportOutput(right->output(0), QualifiedIdentifier::parse("RIGHT"));
    return builder.build();
}

struct EncodedGraph
{
    rfl::Generic wire;
    std::unordered_map<int64_t, rfl::Generic> sharedObjects;
};

rfl::Generic::Object& object(rfl::Generic& value)
{
    return std::get<rfl::Generic::Object>(value.variant());
}

EncodedGraph encode(const AsyncCallGraph& graph)
{
    auto wire = *ReflectionContext{}.reflect(graph);
    std::unordered_map<int64_t, rfl::Generic> sharedObjects;
    for (const auto& [idStr, serializedValue] : std::get<rfl::Generic::Object>(object(wire)["definitions"].variant()))
    {
        const auto id = std::stoll(idStr);
        auto parsed = rfl::json::read<rfl::Generic>(std::get<std::string>(serializedValue.variant()));
        INVARIANT(parsed.has_value(), "Expected valid JSON definition for shared pointer {}", id);
        sharedObjects.emplace(id, std::move(*parsed));
    }
    return EncodedGraph{.wire = std::move(wire), .sharedObjects = std::move(sharedObjects)};
}

AsyncCallGraph decode(const EncodedGraph& encoded)
{
    auto wireCopy = encoded.wire;
    rfl::Generic::Object rawDefinitions;
    for (const auto& [id, value] : encoded.sharedObjects)
    {
        rawDefinitions[std::to_string(id)] = rfl::json::write(value);
    }
    object(wireCopy)["definitions"] = std::move(rawDefinitions);
    const auto parsed = rfl::json::read<rfl::Generic>(rfl::json::write(wireCopy));
    if (!parsed)
    {
        throw CannotDeserialize(parsed.error().what());
    }
    return ReflectionContext{}.unreflect<AsyncCallGraph>(*parsed);
}

rfl::Generic::Array& calls(rfl::Generic& wire)
{
    return std::get<rfl::Generic::Array>(std::get<rfl::Generic::Object>(wire.variant())["calls"].variant());
}

rfl::Generic& callDefinition(EncodedGraph& encoded, size_t index)
{
    const auto id = std::get<int64_t>(calls(encoded.wire)[index].variant());
    return encoded.sharedObjects.at(id);
}

rfl::Generic::Object& nativeOperator(rfl::Generic& call)
{
    return object(object(call)["asyncOperator"]);
}

rfl::Generic::Object& nativeConfig(rfl::Generic& call)
{
    return object(nativeOperator(call)["config"]);
}

rfl::Generic::Object& firstAccessor(rfl::Generic& call)
{
    auto& accessors = std::get<rfl::Generic::Array>(nativeConfig(call)["accessors"].variant());
    return object(accessors.front());
}

rfl::Generic::Object& firstReference(rfl::Generic& call)
{
    return object(firstAccessor(call)["value"]);
}
}

static_assert(!std::is_default_constructible_v<AsyncResultReference>);
static_assert(!std::is_default_constructible_v<InputFieldReference>);
static_assert(!std::is_default_constructible_v<AsyncSourceConfig>);

TEST(AsyncCallGraphTest, SourceConfigKeepsTheTypedGraphAndReflectsItAsAnObject)
{
    static_assert(std::is_same_v<decltype(AsyncSourceConfig::calls), AsyncCallGraph>);
    static_assert(std::is_same_v<decltype(AsyncSourceConfig::channel), std::shared_ptr<HandoffChannel>>);
    const AsyncSourceConfig config{std::make_shared<HandoffChannel>(NonZeroSize{2}), diamond(), NonZeroSize{3}};
    const auto& copy = config;
    EXPECT_EQ(copy.calls.getCalls().front(), config.calls.getCalls().front());
    const auto reflected = ReflectionContext{}.reflect(config);
    auto wire = *reflected;
    EXPECT_TRUE(std::holds_alternative<rfl::Generic::Object>(object(wire).at("calls").variant()));
    const auto restored = ReflectionContext{}.unreflect<AsyncSourceConfig>(reflected);
    EXPECT_NE(restored.channel, config.channel);
    EXPECT_EQ(copy.channel, config.channel);
    EXPECT_EQ(restored.maxConcurrency, NonZeroSize{3});
    EXPECT_EQ(restored.channel->getId(), config.channel->getId());
    EXPECT_EQ(restored.channel->getCapacity(), NonZeroSize{2});
    ASSERT_EQ(restored.calls.getCalls().size(), 3);
    ASSERT_EQ(restored.calls.getOutputs().size(), 2);
    const auto left = restored.calls.getOutputs().at(0).value.getProducer();
    const auto right = restored.calls.getOutputs().at(1).value.getProducer();
    const auto leftInput
        = std::get<AsyncResultReference>(left->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors[0].getSource());
    const auto rightInput
        = std::get<AsyncResultReference>(right->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors[0].getSource());
    EXPECT_EQ(leftInput.getProducer(), rightInput.getProducer());
    EXPECT_EQ(leftInput.getDataType(), INTEGER);
    EXPECT_EQ(rightInput.getDataType(), UNSIGNED);

    auto zeroConcurrency = wire;
    object(zeroConcurrency).at("maxConcurrency") = 0;
    ASSERT_EXCEPTION_ERRORCODE(
        static_cast<void>(ReflectionContext{}.unreflect<AsyncSourceConfig>(Reflected{std::move(zeroConcurrency)})),
        ErrorCode::CannotDeserialize);
}

TEST(AsyncCallGraphTest, OutputHandleOwnsItsProducer)
{
    std::weak_ptr<const AsyncCall> weak;
    auto output = [&]
    {
        AsyncCallGraphBuilder builder{{}};
        const auto producer = makeCall(builder, "Producer", {}, {INTEGER});
        weak = producer;
        return producer->output(0);
    }();
    /// The builder and every other owning handle have gone away.
    EXPECT_FALSE(weak.expired());
    EXPECT_EQ(output.getDataType(), INTEGER);
    EXPECT_EQ(output.getProducer(), weak.lock());
}

#ifndef NO_ASSERT
namespace
{
class AsyncCallGraphDeathTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Testing::BaseUnitTest::SetUpTestSuite();
        /// NOLINTNEXTLINE(misc-include-cleaner) setupLogging is declared by BaseUnitTest's Logger facade.
        Logger::setupLogging("AsyncCallGraphDeathTest.log", LogLevel::LOG_DEBUG, false);
    }
};

TEST_F(AsyncCallGraphDeathTest, ForeignInputViolatesPreconditionDuringSerializationEvenWhenNamesAndTypesAgree)
{
    SKIP_IF_TSAN();
    GTEST_FLAG_SET(death_test_style, "threadsafe");
    const Schema<QualifiedUnboundField, Ordered> schema{QualifiedUnboundField{QualifiedIdentifier::parse("SOURCE.VALUE"), INTEGER}};
    AsyncCallGraphBuilder first{schema};
    const auto field = first.input(QualifiedIdentifier::parse("SOURCE.VALUE"));
    EXPECT_EQ(field.getField(), QualifiedIdentifier::parse("SOURCE.VALUE"));
    EXPECT_EQ(field.getDataType(), INTEGER);
    AsyncCallGraphBuilder malformedBuilder{schema};
    const auto foreignInput = makeCall(malformedBuilder, "BadInput", {field}, {INTEGER});
    malformedBuilder.require(foreignInput);
    const auto malformed = malformedBuilder.build();
    EXPECT_DEATH(static_cast<void>(encode(malformed)), "Precondition violated.*belongs to another graph");
}
}
#endif

TEST(AsyncCallGraphTest, ReflectionPreservesFullyQualifiedCaseSensitiveInputs)
{
    const auto name = QualifiedIdentifier::parse(R"("Input"."Value")");
    const Schema<QualifiedUnboundField, Ordered> schema{QualifiedUnboundField{name, INTEGER}};
    AsyncCallGraphBuilder builder{schema};
    const auto producer = makeCall(builder, "Identity", {builder.input(name)}, {INTEGER});
    builder.exportOutput(producer->output(0), QualifiedIdentifier::parse("OUT"));
    const auto copy = decode(encode(builder.build()));
    EXPECT_EQ(copy.getInputSchema(), schema);
    const auto& input = std::get<InputFieldReference>(
        copy.getCalls().front()->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors.front().getSource());
    EXPECT_EQ(input.getField(), name);
    EXPECT_EQ(input.getDataType(), INTEGER);
}

TEST(AsyncCallGraphTest, BuilderIsSingleUseAndPrunesUnreachableWork)
{
    AsyncCallGraphBuilder builder{{}};
    const auto unused = makeCall(builder, "Unused", {}, {INTEGER});
    const auto required = makeCall(builder, "RequiredEffect", {}, {INTEGER});
    const auto used = makeCall(builder, "Used", {}, {INTEGER});
    builder.require(required);
    builder.exportOutput(used->output(0), QualifiedIdentifier::parse("OUT"));
    auto graph = builder.build();
    ASSERT_EQ(graph.getCalls().size(), 2);
    EXPECT_NE(graph.getCalls()[0], unused);
    EXPECT_EQ(graph.getCalls()[0], required);
    EXPECT_EQ(graph.getCalls()[1], used);
    ASSERT_EQ(graph.getRequiredCalls().size(), 1);
    EXPECT_EQ(graph.getRequiredCalls().front(), required);
}

TEST(AsyncCallGraphTest, ReflectionPreservesDiamondIdentityWithoutDependingOnDefinitionOrder)
{
    const auto original = diamond();
    auto encoded = encode(original);
    EXPECT_EQ(encoded.sharedObjects.size(), 3U);
    EXPECT_TRUE(nativeOperator(callDefinition(encoded, 0)).get("type").has_value());
    EXPECT_FALSE(object(callDefinition(encoded, 0)).get("functionType").has_value());
    std::ranges::reverse(calls(encoded.wire));
    const auto copy = decode(encoded);
    ASSERT_EQ(copy.getCalls().size(), 3);
    ASSERT_EQ(copy.getOutputs().size(), 2);
    const auto left = copy.getOutputs().at(0).value.getProducer();
    const auto right = copy.getOutputs().at(1).value.getProducer();
    EXPECT_EQ(left->getFunctionType(), "Left");
    EXPECT_EQ(right->getFunctionType(), "Right");
    const auto& leftInput
        = std::get<AsyncResultReference>(left->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors.front().getSource());
    const auto& rightInput
        = std::get<AsyncResultReference>(right->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors.front().getSource());
    EXPECT_EQ(leftInput.getProducer(), rightInput.getProducer());
    const auto restoredProducer = leftInput.getProducer()->getAsyncOperator().getAs<AsyncTestOperatorConfig>();
    EXPECT_EQ(restoredProducer->marker, 918);
    EXPECT_EQ(restoredProducer->label, "Producer");
    EXPECT_EQ(leftInput.getProducer()->getResultTypes(), (std::vector<DataType>{INTEGER, UNSIGNED}));
    EXPECT_EQ(leftInput.getDataType(), INTEGER);
    EXPECT_EQ(rightInput.getDataType(), UNSIGNED);
    EXPECT_NE(leftInput.getProducer(), original.getCalls().front());
}

TEST(AsyncCallGraphTest, ReflectionRejectsDanglingDuplicateCyclicAndOutOfRangeReferences)
{
    const auto graph = diamond();
    const ReflectionContext context;
    auto dangling = encode(graph);
    firstReference(callDefinition(dangling, 1))["producer"] = int64_t{999};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decode(dangling)), ErrorCode::CannotDeserialize);
    auto undeclaredDependency = encode(graph);
    firstReference(callDefinition(undeclaredDependency, 1))["producer"] = calls(undeclaredDependency.wire)[2];
    EXPECT_THROW(static_cast<void>(decode(undeclaredDependency)), Exception);
    auto duplicate = encode(graph);
    calls(duplicate.wire)[1] = calls(duplicate.wire)[0];
    EXPECT_THROW(static_cast<void>(decode(duplicate)), Exception);
    auto invalidOutput = encode(graph);
    firstReference(callDefinition(invalidOutput, 1))["output"] = int64_t{99};
    EXPECT_THROW(static_cast<void>(decode(invalidOutput)), Exception);
    auto invalidAlternative = encode(graph);
    firstAccessor(callDefinition(invalidAlternative, 1))["index"] = int64_t{999};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decode(invalidAlternative)), ErrorCode::CannotDeserialize);
    auto wrongAlternative = encode(graph);
    firstAccessor(callDefinition(wrongAlternative, 1))["index"] = int64_t{0};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decode(wrongAlternative)), ErrorCode::CannotDeserialize);
    auto cycle = encode(graph);
    object(callDefinition(cycle, 0))["dependencies"] = rfl::Generic::Array{calls(cycle.wire)[1]};
    EXPECT_THROW(static_cast<void>(decode(cycle)), Exception);
    auto badType = encode(graph);
    auto& types = std::get<rfl::Generic::Array>(nativeConfig(callDefinition(badType, 0))["resultTypes"].variant());
    types[0] = rfl::Generic::Array{int64_t{7}};
    EXPECT_THROW(static_cast<void>(decode(badType)), Exception);

    auto emptySignature = encode(graph);
    nativeOperator(callDefinition(emptySignature, 0))["type"] = std::string{};
    ASSERT_EXCEPTION_ERRORCODE(static_cast<void>(decode(emptySignature)), ErrorCode::CannotDeserialize);

    auto duplicateExport = encode(graph);
    auto& exports = std::get<rfl::Generic::Array>(object(duplicateExport.wire)["outputs"].variant());
    ASSERT_GE(exports.size(), 2U);
    exports[1] = exports[0];
    EXPECT_THROW(static_cast<void>(decode(duplicateExport)), Exception);

    const auto inputName = QualifiedIdentifier::parse("IN.VALUE");
    AsyncCallGraphBuilder inputBuilder{Schema<QualifiedUnboundField, Ordered>{QualifiedUnboundField{inputName, INTEGER}}};
    const auto inputCall = makeCall(inputBuilder, "Read", {inputBuilder.input(inputName)}, {INTEGER});
    inputBuilder.exportOutput(inputCall->output(0), QualifiedIdentifier::parse("OUT"));
    const auto inputEncoded = encode(inputBuilder.build());

    auto duplicateInput = inputEncoded;
    auto& schema = std::get<rfl::Generic::Array>(object(duplicateInput.wire)["inputSchema"].variant());
    ASSERT_EQ(schema.size(), 1U);
    schema.push_back(schema.front());
    EXPECT_THROW(static_cast<void>(decode(duplicateInput)), Exception);

    auto unknownInput = inputEncoded;
    firstAccessor(callDefinition(unknownInput, 0))["value"] = *context.reflect(QualifiedIdentifier::parse("MISSING"));
    EXPECT_THROW(static_cast<void>(decode(unknownInput)), Exception);

    auto emptyResults = inputEncoded;
    nativeConfig(callDefinition(emptyResults, 0))["resultTypes"] = rfl::Generic::Array{};
    EXPECT_THROW(static_cast<void>(decode(emptyResults)), Exception);

    auto undefinedType = inputEncoded;
    auto& undefinedTypes = std::get<rfl::Generic::Array>(nativeConfig(callDefinition(undefinedType, 0))["resultTypes"].variant());
    undefinedTypes.front() = rfl::Generic::Array{int64_t{0}, int64_t{0}};
    EXPECT_THROW(static_cast<void>(decode(undefinedType)), Exception);
}

TEST(AsyncCallGraphTest, NativeConstantsRoundTripAllTypesNullabilityAndExactPayloads)
{
    constexpr std::array types{
        DataType::Type::BOOLEAN,
        DataType::Type::CHAR,
        DataType::Type::UINT8,
        DataType::Type::UINT16,
        DataType::Type::UINT32,
        DataType::Type::UINT64,
        DataType::Type::INT8,
        DataType::Type::INT16,
        DataType::Type::INT32,
        DataType::Type::INT64,
        DataType::Type::FLOAT32,
        DataType::Type::FLOAT64,
        DataType::Type::VARSIZED};
    for (const auto type : types)
    {
        for (const auto nullable : {DataType::NULLABLE::NOT_NULLABLE, DataType::NULLABLE::IS_NULLABLE})
        {
            const DataType dataType{type, nullable};
            visitRuntimeType(
                type,
                [&]<typename T>()
                {
                    const RuntimeValue value = [&]() -> RuntimeValue
                    {
                        if constexpr (std::is_same_v<T, std::string_view>)
                        {
                            return RuntimeValue{dataType, std::string{"a\0b", 3}};
                        }
                        else
                        {
                            return RuntimeValue{dataType, std::numeric_limits<T>::max()};
                        }
                    }();
                    AsyncCallGraphBuilder builder{{}};
                    auto producer = makeCall(builder, "Constant", {value}, {dataType});
                    builder.exportOutput(producer->output(0), QualifiedIdentifier::parse("OUT"));
                    const auto graph = decode(encode(builder.build()));
                    const auto& result = std::get<RuntimeValue>(
                        graph.getCalls().front()->getAsyncOperator().getAs<AsyncTestOperatorConfig>()->accessors.front().getSource());
                    EXPECT_EQ(result.getDataType(), dataType);
                    EXPECT_EQ(result.view().get<T>(), value.view().get<T>());
                });
        }
        const DataType nullableType{type, DataType::NULLABLE::IS_NULLABLE};
        const auto value = RuntimeValue::null(nullableType);
        const auto copy = ReflectionContext{}.unreflect<RuntimeValue>(ReflectionContext{}.reflect(value));
        EXPECT_TRUE(copy.isNull());
        EXPECT_EQ(copy.getDataType(), nullableType);
    }
}

}

/// NOLINTEND(readability-magic-numbers)
