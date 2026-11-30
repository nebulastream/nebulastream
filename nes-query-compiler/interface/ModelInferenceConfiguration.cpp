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
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<ModelInferenceMode> MODE{
    Identifier::parse("mode"),
    "How MODEL_INFERENCE operators run their model on the worker threads, chosen per operator from the model memory budget: "
    "THROUGHPUT copies the model per worker thread if the copies fit, MEMORY always shares one compiled model.",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<ModelInferenceMode, Exception>
                {
                    const auto parsed = EnumWrapper{value}.asEnum<ModelInferenceMode>();
                    if (parsed == ModelInferenceMode::THROUGHPUT || parsed == ModelInferenceMode::MEMORY)
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid model inference mode, must be THROUGHPUT or MEMORY: {}", value)};
                });
    },
    ModelInferenceMode::MEMORY,
    "MEMORY"};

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
    return createConfigSchema(Identifier::parse("model_inference"), MODE, COPY_MAX_SIZE_IN_BYTES);
}

ModelInferenceConfiguration ModelInferenceConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {config.get(MODE), config.get(COPY_MAX_SIZE_IN_BYTES)};
}
}
