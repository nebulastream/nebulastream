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
#include <functional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/ArithmeticalFunctions/AbsoluteLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/CeilLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/DivLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/ExpLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/FloorLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/ModuloLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/MulLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/PowLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/RoundLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/SqrtLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/SubLogicalFunction.hpp>
#include <Functions/BooleanFunctions/AndLogicalFunction.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/BooleanFunctions/IsNaNLogicalFunction.hpp>
#include <Functions/BooleanFunctions/IsNullCheckLogicalFunction.hpp>
#include <Functions/BooleanFunctions/NegateLogicalFunction.hpp>
#include <Functions/BooleanFunctions/OrLogicalFunction.hpp>
#include <Functions/CastFromUnixTimestampLogicalFunction.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/CastToUnixTimestampLogicalFunction.hpp>
#include <Functions/CharLengthLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/GreaterEqualsLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/GreaterLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/LessEqualsLogicalFunction.hpp>
#include <Functions/ComparisonFunctions/LessLogicalFunction.hpp>
#include <Functions/ConcatLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/ExtractFromTimestampLogicalFunction.hpp>
#include <Functions/FromBase64LogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/OctetLengthLogicalFunction.hpp>
#include <Functions/ToBase64LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Functions/VarSizedToNumericLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <BaseUnitTest.hpp>

namespace NES
{
namespace
{

using UnaryFactory = std::function<LogicalFunction(const LogicalFunction&)>;
using BinaryFactory = std::function<LogicalFunction(const LogicalFunction&, const LogicalFunction&)>;

template <typename Function>
std::pair<std::string_view, UnaryFactory> unary()
{
    return {Function::NAME, [](const LogicalFunction& child) { return Function{child}; }};
}

template <typename Function>
std::pair<std::string_view, BinaryFactory> binary()
{
    return {Function::NAME, [](const LogicalFunction& left, const LogicalFunction& right) { return Function{left, right}; }};
}

class LogicalFunctionHashTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("LogicalFunctionHashTest.log", LogLevel::LOG_DEBUG); }

    static std::size_t hashOf(const LogicalFunction& function) { return std::hash<LogicalFunction>{}(function); }

    static LogicalFunction field(const std::string& name) { return UnboundFieldAccessLogicalFunction{Identifier::parse(name)}; }

    static DataType dataType(const DataType::Type kind) { return DataTypeProvider::provideDataType(kind); }

    LogicalFunction fieldA = field("a");
    LogicalFunction fieldB = field("b");
    LogicalFunction fieldC = field("c");
};

TEST_F(LogicalFunctionHashTest, UnaryFunctionsDistinguishTheirChild)
{
    const std::vector<std::pair<std::string_view, UnaryFactory>> unaryFunctions{
        unary<AbsoluteLogicalFunction>(),
        unary<CeilLogicalFunction>(),
        unary<ExpLogicalFunction>(),
        unary<FloorLogicalFunction>(),
        unary<RoundLogicalFunction>(),
        unary<SqrtLogicalFunction>(),
        unary<NegateLogicalFunction>(),
        unary<IsNaNLogicalFunction>(),
        unary<IsNullCheckLogicalFunction>(),
        unary<CharLengthLogicalFunction>(),
        unary<OctetLengthLogicalFunction>(),
        unary<FromBase64LogicalFunction>(),
        unary<ToBase64LogicalFunction>(),
        unary<CastToUnixTimestampLogicalFunction>(),
        unary<CastFromUnixTimestampLogicalFunction>(),
        {VarSizedToNumericLogicalFunction::NAME,
         [](const LogicalFunction& child) { return VarSizedToNumericLogicalFunction{child, dataType(DataType::Type::INT32)}; }},
        {"ExtractFromTimestamp",
         [](const LogicalFunction& child) { return ExtractFromTimestampLogicalFunction{TimestampUnit::Day, child}; }},
    };

    for (const auto& [name, create] : unaryFunctions)
    {
        SCOPED_TRACE(name);
        EXPECT_EQ(hashOf(create(fieldA)), hashOf(create(fieldA)));
        EXPECT_NE(hashOf(create(fieldA)), hashOf(create(fieldB)));
    }
}

TEST_F(LogicalFunctionHashTest, CommutativeFunctionsIgnoreOperandOrder)
{
    const std::vector commutativeFunctions{
        binary<AddLogicalFunction>(),
        binary<MulLogicalFunction>(),
        binary<AndLogicalFunction>(),
        binary<OrLogicalFunction>(),
        binary<EqualsLogicalFunction>(),
    };

    for (const auto& [name, create] : commutativeFunctions)
    {
        SCOPED_TRACE(name);
        ASSERT_EQ(create(fieldA, fieldB), create(fieldB, fieldA));
        EXPECT_EQ(hashOf(create(fieldA, fieldB)), hashOf(create(fieldB, fieldA)));
        EXPECT_NE(hashOf(create(fieldA, fieldB)), hashOf(create(fieldA, fieldC)));
    }
}

TEST_F(LogicalFunctionHashTest, OrderedFunctionsDistinguishOperandOrder)
{
    const std::vector orderedFunctions{
        binary<SubLogicalFunction>(),
        binary<DivLogicalFunction>(),
        binary<ModuloLogicalFunction>(),
        binary<PowLogicalFunction>(),
        binary<GreaterLogicalFunction>(),
        binary<GreaterEqualsLogicalFunction>(),
        binary<LessLogicalFunction>(),
        binary<LessEqualsLogicalFunction>(),
        binary<ConcatLogicalFunction>(),
    };

    for (const auto& [name, create] : orderedFunctions)
    {
        SCOPED_TRACE(name);
        EXPECT_NE(hashOf(create(fieldA, fieldB)), hashOf(create(fieldB, fieldA)));
        EXPECT_NE(hashOf(create(fieldA, fieldB)), hashOf(create(fieldA, fieldC)));
    }
}

TEST_F(LogicalFunctionHashTest, FunctionsOfDifferentTypesOverSameChildrenDiffer)
{
    EXPECT_NE(hashOf(AddLogicalFunction{fieldA, fieldB}), hashOf(MulLogicalFunction{fieldA, fieldB}));
    EXPECT_NE(hashOf(AbsoluteLogicalFunction{fieldA}), hashOf(CeilLogicalFunction{fieldA}));
    EXPECT_NE(hashOf(AbsoluteLogicalFunction{fieldA}), hashOf(fieldA));
}

TEST_F(LogicalFunctionHashTest, ConstantValueDistinguishesValues)
{
    const auto one = ConstantValueLogicalFunction{dataType(DataType::Type::INT32), "1"};
    const auto two = ConstantValueLogicalFunction{dataType(DataType::Type::INT32), "2"};
    EXPECT_EQ(hashOf(one), hashOf(ConstantValueLogicalFunction{dataType(DataType::Type::INT32), "1"}));
    EXPECT_NE(hashOf(one), hashOf(two));
}

TEST_F(LogicalFunctionHashTest, ExtractFromTimestampDistinguishesUnits)
{
    EXPECT_NE(
        hashOf(ExtractFromTimestampLogicalFunction{TimestampUnit::Day, fieldA}),
        hashOf(ExtractFromTimestampLogicalFunction{TimestampUnit::Month, fieldA}));
}

TEST_F(LogicalFunctionHashTest, CastToTypeHashFollowsEquality)
{
    const auto castOfA = CastToTypeLogicalFunction{dataType(DataType::Type::INT64), fieldA};
    const auto castOfB = CastToTypeLogicalFunction{dataType(DataType::Type::INT64), fieldB};
    ASSERT_EQ(castOfA, castOfB);
    EXPECT_EQ(hashOf(castOfA), hashOf(castOfB));
    EXPECT_NE(hashOf(castOfA), hashOf(CastToTypeLogicalFunction{dataType(DataType::Type::FLOAT64), fieldA}));
}

}
}
