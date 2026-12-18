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
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <DataTypes/DataType.hpp>
#include <DataTypes/RuntimeValue.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Util/Reflection.hpp>
#include <gtest/gtest.h>
#include <rfl/Generic.hpp>

namespace NES
{
namespace
{
/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const DataType INTEGER{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE};
const DataType NULLABLE{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE};

/// NOLINTEND(bugprone-throwing-static-initialization)

AsyncCallGraphBuilder inputBuilder()
{
    return AsyncCallGraphBuilder{
        Schema<QualifiedUnboundField, Ordered>{QualifiedUnboundField{QualifiedIdentifier::parse("INPUT"), INTEGER}}};
}
}

TEST(AsyncInputAccessorTest, ConstantValuesWorkWithAnEmptyStandaloneRow)
{
    const AsyncInputAccessor accessor{RuntimeValue{int64_t{42}}};
    const auto value = accessor(AsyncInputValues{});
    EXPECT_EQ(value.view().get<int64_t>(), 42);
    EXPECT_EQ(accessor.getDataType(), INTEGER);
}

TEST(AsyncInputAccessorTest, RowsRetainProviderAndResolveIndependentValues)
{
    const auto [accessor, rows] = []
    {
        auto builder = inputBuilder();
        const AsyncInputAccessor original{builder.input(QualifiedIdentifier::parse("INPUT"))};
        auto copied = original;
        const auto graph = builder.build();
        const auto owner = std::make_shared<int64_t>(23);
        return std::pair{
            std::move(copied),
            std::pair{
                graph.createInputValues([owner](const InputFieldReference&) { return RuntimeValue{*owner}; }, {}),
                graph.createInputValues([](const InputFieldReference&) { return RuntimeValue{int64_t{47}}; }, {})}};
    }();
    const auto firstValue = accessor(rows.first);
    const auto secondValue = accessor(rows.second);
    const auto repeated = accessor(rows.first);
    EXPECT_EQ(accessor.getDataType(), INTEGER);
    EXPECT_EQ(firstValue.view().get<int64_t>(), 23);
    EXPECT_EQ(secondValue.view().get<int64_t>(), 47);
    EXPECT_EQ(repeated.view().get<int64_t>(), 23);
}

TEST(AsyncInputAccessorTest, TypedNullAndOwningBinaryConstantReflectWithoutGraphContext)
{
    const ReflectionContext context;
    const AsyncInputAccessor nullValue{RuntimeValue::null(NULLABLE)};
    const auto reflectedNull = context.reflect(nullValue);
    const auto& accessorVariant = std::get<rfl::Generic::Object>(reflectedNull->variant());
    EXPECT_EQ(std::get<int64_t>(accessorVariant.at("index").variant()), 0);
    const auto restoredNull = context.unreflect<AsyncInputAccessor>(reflectedNull);
    EXPECT_EQ(restoredNull.getDataType(), NULLABLE);
    EXPECT_TRUE(restoredNull(AsyncInputValues{}).isNull());
    const auto binary = []
    {
        std::string temporary(256, 'x');
        temporary[8] = '\0';
        return AsyncInputAccessor{RuntimeValue{std::move(temporary)}};
    }();
    const auto restored = context.unreflect<AsyncInputAccessor>(context.reflect(binary));
    const auto value = restored(AsyncInputValues{});
    const auto bytes = value.view().get<std::string_view>();
    ASSERT_EQ(bytes.size(), 256);
    EXPECT_EQ(bytes[8], '\0');
    EXPECT_EQ(bytes.back(), 'x');
}
}
