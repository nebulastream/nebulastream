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

#include <ModelInferenceConfiguration.hpp>

#include <cstdint>
#include <expected>
#include <limits>
#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/ModelInferenceMode.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<ModelInferenceMode> MODE{
    Identifier::parse("mode"),
    fmt::format(
        "How MODEL_INFERENCE operators run their model on the worker threads: {}. THROUGHPUT and MEMORY choose per operator "
        "from the model memory budget, COPY and SHARED force one case.",
        enumPipeList<ModelInferenceMode>()),
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<ModelInferenceMode, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<ModelInferenceMode>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{
                        InvalidConfigParameter("Invalid model inference mode, must be one of {}: {}", enumPipeList<ModelInferenceMode>(), value)};
                });
    },
    ModelInferenceMode::THROUGHPUT,
    "THROUGHPUT"};

const ConfigField<uint64_t> NUM_STREAMS{
    Identifier::parse("num_streams"),
    "OpenVINO num_streams (inferences of one compiled model at once) in SHARED mode, capped at the worker threads. 0 = one per "
    "worker thread.",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    uint64_t{0}};

const ConfigField<uint64_t> COPY_MAX_SIZE_IN_BYTES{
    Identifier::parse("copy_max_size_in_bytes"),
    "THROUGHPUT mode copies the model per worker thread up to this model size, if the copies fit the model memory budget.",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    std::numeric_limits<uint64_t>::max()};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> ModelInferenceConfiguration::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("model_inference"), MODE, NUM_STREAMS, COPY_MAX_SIZE_IN_BYTES);
}

ModelInferenceConfiguration ModelInferenceConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {config.get(MODE), config.get(NUM_STREAMS), config.get(COPY_MAX_SIZE_IN_BYTES)};
}
}
