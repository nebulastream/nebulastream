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

/// What the systests cannot observe: that every IMAGE_* function survives a reflection round trip as the same kind,
/// equality, the explain form and the argument-count check. Execution and type inference are covered by the systests.

#include <cstddef>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/ImageLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Image/ImageFunction.hpp>
#include <Serialization/LogicalFunctionReflection.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <LogicalFunctionRegistry.hpp>

namespace NES
{
namespace
{
std::vector<LogicalFunction> arguments(size_t count)
{
    std::vector<LogicalFunction> children{ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::VARSIZED), "x"}};
    for (size_t i = 1; i < count; ++i)
    {
        children.emplace_back(ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::INT64), std::to_string(i)});
    }
    return children;
}
}

TEST(ImageLogicalFunctionTest, EveryKindSurvivesAReflectionRoundTrip)
{
    for (const auto& info : IMAGE_FUNCTIONS)
    {
        SCOPED_TRACE(std::string(info.name));
        const auto original = LogicalFunction{ImageLogicalFunction{info.kind, arguments(info.arity)}};
        const auto deserialized = ReflectionContext{}.unreflect<LogicalFunction>(ReflectionContext{}.reflect(original));
        EXPECT_TRUE(original == deserialized);
        EXPECT_EQ(deserialized.getType(), info.name);
    }
}

TEST(ImageLogicalFunctionTest, KindsAreNotEqual)
{
    const auto hsv = ImageLogicalFunction{ImageFunctionKind::BgrToHsv, arguments(1)};
    EXPECT_TRUE(hsv == ImageLogicalFunction(ImageFunctionKind::BgrToHsv, arguments(1)));
    /// IMAGE_IN_RANGE and IMAGE_READ_7SEG both take seven arguments: the same children, different operations.
    EXPECT_FALSE(
        ImageLogicalFunction(ImageFunctionKind::InRange, arguments(7))
        == ImageLogicalFunction(ImageFunctionKind::ReadSevenSegment, arguments(7)));
}

TEST(ImageLogicalFunctionTest, ExplainUsesTheSqlName)
{
    const auto crop = ImageLogicalFunction{ImageFunctionKind::Crop, arguments(5)};
    EXPECT_TRUE(crop.explain(ExplainVerbosity::Short).starts_with("IMAGE_CROP("));
}

TEST(ImageLogicalFunctionTest, RegistryChecksTheArgumentCount)
{
    const auto factory = LogicalFunctionRegistry::instance().find("IMAGE_IN_RANGE");
    if (not factory.has_value())
    {
        FAIL() << "IMAGE_IN_RANGE is not registered";
    }
    EXPECT_ANY_THROW((void)(*factory)(LogicalFunctionRegistryArguments{.children = arguments(6)}));
    EXPECT_NO_THROW((void)(*factory)(LogicalFunctionRegistryArguments{.children = arguments(7)}));
}

}
