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

#include <string_view>
#include <vector>

#include <gtest/gtest.h>
#include <Model.hpp>
#include <StableHlo.hpp>

namespace NES
{

namespace
{
class StableHloTest : public ::testing::Test
{
};
}

TEST_F(StableHloTest, ReadsTheSignatureOfMain)
{
    /// As jax.export writes it: attributes with strings that contain brackets, and several results.
    constexpr std::string_view Module = R"(module @jit_f attributes {mhlo.num_partitions = 1 : i32} {
  func.func private @helper(%arg0: tensor<2xf64>) -> tensor<2xf64> { return %arg0 : tensor<2xf64> }
  func.func public @main(%arg0: tensor<1x3x224x224xf32> {mhlo.layout_mode = "default", jax.arg_info = "x[(0)]"},
                         %arg1: tensor<i64>) -> (tensor<1x1000xbf16> {jax.result_info = "result[0]>"}, tensor<1x5xi1>) {
    return %0, %1 : tensor<1x1000xbf16>, tensor<1x5xi1>
  }
})";
    const auto signature = parseStableHloSignature(Module);
    ASSERT_TRUE(signature.has_value()) << signature.error();
    EXPECT_EQ(
        signature->inputs,
        (std::vector{
            TensorSpec{.name = "arg0", .type = TensorElementType::F32, .shape = {1, 3, 224, 224}},
            TensorSpec{.name = "arg1", .type = TensorElementType::I64, .shape = {}}}));
    EXPECT_EQ(
        signature->outputs,
        (std::vector{
            TensorSpec{.name = "result0", .type = TensorElementType::BF16, .shape = {1, 1000}},
            TensorSpec{.name = "result1", .type = TensorElementType::BOOLEAN, .shape = {1, 5}}}));
}

TEST_F(StableHloTest, ReadsASingleResult)
{
    const auto signature = parseStableHloSignature(
        "func.func @main(%a: tensor<4xui8>) -> tensor<4xf16> attributes {x = 1} {\n return %a : tensor<4xf16>\n}");
    ASSERT_TRUE(signature.has_value()) << signature.error();
    EXPECT_EQ(signature->outputs, (std::vector{TensorSpec{.name = "result0", .type = TensorElementType::F16, .shape = {4}}}));
}

TEST_F(StableHloTest, RejectsOtherModules)
{
    for (const auto* module :
         {"func.func @other(%a: tensor<4xf32>) -> tensor<4xf32> {}",
          "func.func @main(%a: tensor<?x4xf32>) -> tensor<4xf32> {}",
          "func.func @main(%a: tensor<4xcomplex<f32>>) -> tensor<4xf32> {}",
          "func.func @main(%a: tensor<4xf32>) {}",
          "func.func @main() -> tensor<4xf32> {}",
          "func.func @main(%a: tensor<4xf32>"})
    {
        EXPECT_FALSE(parseStableHloSignature(module).has_value()) << module;
    }
}

}
