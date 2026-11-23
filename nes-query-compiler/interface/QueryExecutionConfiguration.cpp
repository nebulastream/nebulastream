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

#include <QueryExecutionConfiguration.hpp>

#include <cstdint>
#include <expected>
#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Enums/EnumWrapper.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/ExecutionMode.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Variant.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<ExecutionMode> EXECUTION_MODE{
    Identifier::parse("execution_mode"),
    fmt::format("Execution mode for the query compiler: {}", enumPipeList<ExecutionMode>()),
    [](const ConfigLiteral& literal)
    {
        return tryGetOr<std::string>(literal, expectedType<std::string>())
            .and_then(
                [](std::string value) -> std::expected<ExecutionMode, Exception>
                {
                    if (const auto parsed = EnumWrapper{value}.asEnum<ExecutionMode>())
                    {
                        return *parsed;
                    }
                    return std::unexpected{InvalidConfigParameter("Invalid execution mode, must be COMPILER or INTERPRETER: {}", value)};
                });
    },
    ExecutionMode::COMPILER,
    "COMPILER"};

const ConfigField<bool> NAUTILUS_INLINING{
    Identifier::parse("nautilus_inlining"),
    "Enables proxy function inlining in nautilus. (only relevant with COMPILER execution mode). Defaults to whether this build "
    "applied the inlining pass (NES_ENABLE_NAUTILUS_INLINING); enabling it without the pass has no effect.",
    NES_NAUTILUS_INLINING_ACTIVE};

const ConfigField<uint64_t> OPERATOR_BUFFER_SIZE{
    Identifier::parse("operator_buffer_size"),
    "Buffer size of a operator e.g. during scan",
    [](const ConfigLiteral& literal)
    { return tryGetOr<int64_t>(literal, expectedType<uint64_t>()).and_then(narrowConfigValue<int64_t, uint64_t>); },
    uint64_t{4096}};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> QueryExecutionConfiguration::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("default_query_execution"), EXECUTION_MODE, NAUTILUS_INLINING, OPERATOR_BUFFER_SIZE);
}

QueryExecutionConfiguration QueryExecutionConfiguration::fromConfig(const InstantiatedConfig& config)
{
    const bool nautilusInlining = config.get(NAUTILUS_INLINING);
    if (nautilusInlining && !NES_NAUTILUS_INLINING_ACTIVE)
    {
        NES_WARNING(
            "nautilus_inlining is enabled, but this build did not apply the nautilus inlining pass "
            "(NES_ENABLE_NAUTILUS_INLINING). Proxy functions will not be inlined.");
    }
    return {config.get(EXECUTION_MODE), nautilusInlining, config.get(OPERATOR_BUFFER_SIZE)};
}

}
