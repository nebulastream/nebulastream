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

#include <filesystem>
#include <vector>

#include <NvInfer.h>

#include <Model.hpp>

namespace NES
{

struct TensorRtOptions;

/// The process's TensorRT runtime, loaded from the library path at the first use.
nvinfer1::IRuntime& tensorRtRuntime();

/// The serialized TensorRT engine of a model: the content of a .plan file, or the engine built from an .onnx file with `options`, whose
/// inputs are `inputs`. A build takes minutes. Its result goes into the cache of converted models (tensorrt-engine) under the content of
/// the file, the options, the TensorRT version and the GPU type, as an engine runs only with those. One build runs at a time.
std::vector<char>
loadTensorRtEngine(const std::filesystem::path& model, const std::vector<TensorSpec>& inputs, const TensorRtOptions& options);

}
