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

#include <Calcite/QueryOptimizerConfiguration.hpp>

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
#include <OperatorConfiguration.hpp>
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

const ConfigField<MemoryLayoutPolicy> MEMORY_LAYOUT{
    Identifier::parse("memory_layout"),
    "Layout of the buffers between pipelines, where neither a source nor the sink fixes it [ROW|COLUMNAR].",
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<MemoryLayoutPolicy, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<MemoryLayoutPolicy>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid memory layout, must be ROW or COLUMNAR: {}", value)};
                });
    },
    MemoryLayoutPolicy::ROW,
    "ROW"};

const ConfigField<bool> FINITE_INPUTS{
    Identifier::parse("finite_inputs"),
    "All inputs end (e.g. files): joins and aggregations without a window run over the whole input and emit at its end. "
    "Without it, they are rejected.",
    [](const ConfigLiteral& literal) { return tryGetOr<bool>(literal, expectedType<bool>()); },
    false};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> QueryOptimizerConfiguration::getConfigSchema()
{
    return createConfigSchema(
        Identifier::parse("optimizer"),
        JOIN_STRATEGY,
        MEMORY_LAYOUT,
        FINITE_INPUTS,
        QueryOptimizerNetworkConfiguration::getConfigSchema(),
        OperatorConfiguration::getConfigSchema());
}

QueryOptimizerConfiguration QueryOptimizerConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {
        config.get(JOIN_STRATEGY),
        config.get(MEMORY_LAYOUT),
        config.get(FINITE_INPUTS),
        QueryOptimizerNetworkConfiguration::fromConfig(config),
        OperatorConfiguration::fromConfig(config)};
}

}
