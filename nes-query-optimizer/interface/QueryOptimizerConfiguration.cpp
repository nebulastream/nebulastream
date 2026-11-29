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

#include <QueryOptimizerConfiguration.hpp>

#include <expected>
#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Variant.hpp>
#include <ErrorHandling.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<StreamJoinStrategy> JOIN_STRATEGY{
    Identifier::parse("join_strategy"),
    "Join Strategy"
    "[NESTED_LOOP_JOIN|HASH_JOIN|OPTIMIZER_CHOOSES].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<StreamJoinStrategy, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<StreamJoinStrategy>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter(
                        "Invalid join strategy, must be NESTED_LOOP_JOIN, HASH_JOIN or OPTIMIZER_CHOOSES: {}", value)};
                });
    },
    StreamJoinStrategy::OPTIMIZER_CHOOSES,
    "OPTIMIZER_CHOOSES"};

const ConfigField<UdfProcessLayout> UDF_PROCESS_LAYOUT{
    Identifier::parse("udf_process_layout"),
    "How the batches of a UDF process hold the fields that its UDFs do not read or write: in Arrow columns (ARROW), or in the row "
    "layout of NES in the same buffer (HYBRID), which needs the process protocol SHARED_MEMORY_ZERO_COPY [ARROW|HYBRID].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<UdfProcessLayout, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<UdfProcessLayout>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid udf_process_layout, must be ARROW or HYBRID: {}", value)};
                });
    },
    UdfProcessLayout::ARROW,
    "ARROW"};
const ConfigField<uint64_t> INFERENCE_THREADS{
    Identifier::parse("inference_threads"),
    "Threads of their own for each model operator (MODEL_INFERENCE), which share one compiled model; 0 runs the model on the worker "
    "threads, in the pipeline of the operator.",
    [](const ConfigLiteral& literal) -> std::expected<uint64_t, Exception>
    {
        return tryGetOr<int64_t>(literal, expectedType<int64_t>())
            .and_then(
                [](const int64_t value) -> std::expected<uint64_t, Exception>
                {
                    if (value < 0)
                    {
                        return std::unexpected{InvalidConfigParameter("Invalid inference_threads, must not be negative: {}", value)};
                    }
                    return static_cast<uint64_t>(value);
                });
    },
    uint64_t{0},
    "0"};
const ConfigField<InferenceDevice> INFERENCE_DEVICE{
    Identifier::parse("inference_device"),
    "Where model operators on inference threads of their own run: CPU (OpenVINO) or GPU (prototype: ONNX Runtime with CUDA, for "
    "models from .onnx files) [CPU|GPU].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<InferenceDevice, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<InferenceDevice>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid inference_device, must be CPU or GPU: {}", value)};
                });
    },
    InferenceDevice::CPU,
    "CPU"};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> QueryOptimizerConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("optimizer"), JOIN_STRATEGY, UDF_PROCESS_LAYOUT, INFERENCE_THREADS, INFERENCE_DEVICE, QueryOptimizerNetworkConfiguration::getConfigSchema());
}

QueryOptimizerConfiguration QueryOptimizerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {config.get(JOIN_STRATEGY), QueryOptimizerNetworkConfiguration::fromConfig(config), config.get(UDF_PROCESS_LAYOUT), config.get(INFERENCE_THREADS), config.get(INFERENCE_DEVICE)};
}

}
