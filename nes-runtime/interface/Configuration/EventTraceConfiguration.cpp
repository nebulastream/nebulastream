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
#include <Configuration/EventTraceConfiguration.hpp>

#include <string>
#include <Configurations/ConfigField.hpp>
#include <Configurations/InstantiatedConfigValue.hpp>
#include <Identifiers/Identifier.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>

namespace NES
{

namespace
{

/// NOLINTBEGIN(bugprone-throwing-static-initialization)
const ConfigField<bool> ENABLED{
    Identifier::parse("enabled"),
    "Whether the worker records the event trace from its start. Needs a build with an event trace backend.",
    false};

const ConfigField<std::string> QUERY{
    Identifier::parse("query"),
    "Records per-buffer events only for queries whose printed QueryId contains this text. Empty selects every query.",
    std::string{}};

const ConfigField<std::string> PREFIX{
    Identifier::parse("prefix"),
    "Path prefix of the files of the ring backend, <prefix>.<pid>.bin and <prefix>.<pid>.plan.",
    std::string{"nes-event-trace"}};
/// NOLINTEND(bugprone-throwing-static-initialization)

}

Schema<QualifiedErasedConfigField, Ordered> EventTraceConfiguration::getConfigSchema()
{
    return createConfigSchema(Identifier::parse("event_trace"), ENABLED, QUERY, PREFIX);
}

EventTraceConfiguration EventTraceConfiguration::fromConfig(const InstantiatedConfig& config)
{
    return {config.get(ENABLED), config.get(QUERY), config.get(PREFIX)};
}
}
