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

#pragma once

#include <expected>
#include <filesystem>
#include <string>
#include <string_view>
#include <vector>

#include <Model.hpp>

namespace NES
{

/// The inputs and outputs of the function @main of a StableHLO module in the MLIR text format, as a model on the TPU has it
/// (CREATE MODEL ... SET ('TPU' AS DEVICE)). PJRT compiles the module, but tells the shapes of its inputs only through the module.
struct StableHloSignature
{
    std::vector<TensorSpec> inputs;
    std::vector<TensorSpec> outputs;
};

/// Reads the signature of @main, e.g. "func.func public @main(%arg0: tensor<1x4xf32> {...}) -> (tensor<1xf32> {...})". Each tensor
/// must have a static shape and an element type of TensorElementType. The inputs are named arg0, arg1, ..., the outputs result0, ...
/// Returns an error message for other texts.
std::expected<StableHloSignature, std::string> parseStableHloSignature(std::string_view module);

/// The text of a StableHLO module file, read at once (a module with its weights as constants has hundreds of MB). Throws
/// CannotLoadModel if the file cannot be read.
std::string readStableHloModule(const std::filesystem::path& path);

}
