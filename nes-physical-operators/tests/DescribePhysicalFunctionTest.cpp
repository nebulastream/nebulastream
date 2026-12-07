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
#include <string_view>
#include <Functions/BooleanFunctions/AndPhysicalFunction.hpp>
#include <Functions/BooleanFunctions/NegatePhysicalFunction.hpp>
#include <Functions/ConstantValueVariableSizePhysicalFunction.hpp>
#include <Functions/FieldAccessPhysicalFunction.hpp>
#include <Functions/PhysicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <gtest/gtest.h>

namespace NES
{

TEST(DescribePhysicalFunctionTest, NegateKeepsTheGroupingOfItsArgument)
{
    const PhysicalFunction a = FieldAccessPhysicalFunction{Identifier::parse("A")};
    const PhysicalFunction b = FieldAccessPhysicalFunction{Identifier::parse("B")};

    EXPECT_EQ(NegatePhysicalFunction(AndPhysicalFunction(a, b)).describe(), "NOT(A AND B)");
    EXPECT_EQ(AndPhysicalFunction(NegatePhysicalFunction(a), b).describe(), "NOT(A) AND B");
}

TEST(DescribePhysicalFunctionTest, LiteralStaysOnOneLine)
{
    constexpr std::string_view value = "x\ny\r";
    const ConstantValueVariableSizePhysicalFunction literal(reinterpret_cast<const int8_t*>(value.data()), value.size());

    EXPECT_EQ(literal.describe(), R"('x\ny\r')");
}

}
