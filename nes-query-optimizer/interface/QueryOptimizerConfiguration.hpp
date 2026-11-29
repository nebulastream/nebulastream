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

#include <cstdint>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{

enum class StreamJoinStrategy : uint8_t
{
    NESTED_LOOP_JOIN,
    HASH_JOIN,
    OPTIMIZER_CHOOSES
};

/// How the batches of a UDF process hold the fields that its UDFs do not read or write: in Arrow columns as the others (ARROW), or in
/// the row layout of NES in a row region of the same buffer (HYBRID), see ArrowBufferRef. HYBRID needs the protocol
/// SHARED_MEMORY_ZERO_COPY, as the process leaves these fields where they are.
enum class UdfProcessLayout : uint8_t
{
    ARROW,
    HYBRID
};

/// Where the model operators that run on inference threads of their own (inference_threads > 0) run: on the CPU (OpenVINO), or on
/// the GPU (prototype: ONNX Runtime with CUDA, for models registered from .onnx files).
enum class InferenceDevice : uint8_t
{
    CPU,
    GPU
};

struct QueryOptimizerConfiguration
{
    static Schema<QualifiedErasedConfigField, Ordered> getConfigSchema();

    QueryOptimizerConfiguration() = delete;

    QueryOptimizerConfiguration(
        StreamJoinStrategy joinStrategy,
        QueryOptimizerNetworkConfiguration network,
        UdfProcessLayout udfProcessLayout = UdfProcessLayout::ARROW,
        uint64_t inferenceThreads = 0,
        InferenceDevice inferenceDevice = InferenceDevice::CPU)
        : joinStrategy(joinStrategy)
        , network(network)
        , udfProcessLayout(udfProcessLayout)
        , inferenceThreads(inferenceThreads)
        , inferenceDevice(inferenceDevice)
    {
    }

    StreamJoinStrategy joinStrategy;
    QueryOptimizerNetworkConfiguration network;
    UdfProcessLayout udfProcessLayout;
    /// With 0, a model operator runs in its pipeline, on the worker threads. Otherwise the plan is cut at each model operator into an
    /// `Inference` sink and source, and the source runs the model on this many threads of its own, with one compiled model.
    uint64_t inferenceThreads;
    InferenceDevice inferenceDevice;

    static QueryOptimizerConfiguration fromConfig(const InstantiatedConfig& config);
};

}
