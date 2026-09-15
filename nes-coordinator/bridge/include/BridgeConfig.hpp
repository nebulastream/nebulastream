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
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <rust/cxx.h>

/// Frontend startup configuration and worker options stored in the catalog.
namespace NES::Bridge
{

enum class WorkerMode : uint8_t;
class PlannerBridge;
struct ResolvedSourceConfig;

inline constexpr std::string_view embeddedDefaultHost = "localhost:8080";

/// The frontend's fallback host for SQL statements that omit a HOST clause.
[[nodiscard]] std::optional<Host> defaultHostFor(WorkerMode mode);

/// Loads the optimizer subtree of the CLI setup. An empty setup uses the schema defaults.
std::unique_ptr<PlannerBridge> make_planner_from_setup(rust::Str setupYaml, WorkerMode mode);

/// Validates connector settings from CLI YAML and serializes the resolved settings for the catalog.
ResolvedSourceConfig resolve_setup_source(rust::Str sourceType, rust::Str host, rust::Str sourceConfig, rust::Str parserConfig);
rust::String resolve_setup_sink(rust::Str sinkType, rust::Str host, rust::Str sinkConfig, rust::Str parserConfig);

struct SplitConfig
{
    Schema<LiteralConfigValue, Ordered> optimizer;
    Schema<LiteralConfigValue, Ordered> worker;
};

/// Splits options into those under `optimizer` and all others, which belong to the worker.
SplitConfig splitOptimizerConfig(const Schema<LiteralConfigValue, Ordered>& literals);

/// Reads options from a JSON object of dotted names and values,
/// for example `{"worker.query_engine.number_of_worker_threads": "4"}`.
Schema<LiteralConfigValue, Ordered> literalsFromJson(const std::string& json);

/// Renders one option as it is written in a SET clause:
/// `'4' AS "worker"."query_engine"."number_of_worker_threads"`.
std::string literalToSql(const LiteralConfigValue& literal);

}
