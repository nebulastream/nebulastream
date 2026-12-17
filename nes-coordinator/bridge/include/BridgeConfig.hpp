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
#include <string>

#include <Configurations/ConfigLiteral.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <rust/cxx.h>

namespace NES::Bridge
{

enum class WorkerMode : uint8_t;
struct PlannerBridge;
struct ResolvedSourceConfig;
struct SplitOptions;

/// Reads a JSON object of options, each a dotted name with its value as a string:
///     {"worker.query_engine.number_of_worker_threads": "4"}
/// Throws when the text is not such an object, or when a name or a value does not parse.
Schema<LiteralConfigValue, Ordered> parseOptions(rust::Str optionsJson);

/// Resolves the optimizer options of the CLI setup, a JSON object in the same form.
/// An empty object uses the schema defaults.
std::unique_ptr<PlannerBridge> make_planner(rust::Str optionsJson, WorkerMode mode);

/// Splits `--name=value` arguments into the optimizer's options and the worker's.
SplitOptions split_options(const rust::Vec<rust::String>& arguments);

/// Validates the connector settings of the CLI setup and serializes the resolved settings for the catalog.
/// Each config is a JSON object in the same form, and each option has an unqualified name.
ResolvedSourceConfig resolve_setup_source(rust::Str sourceType, rust::Str worker, rust::Str sourceConfig, rust::Str parserConfig);
rust::String resolve_setup_sink(rust::Str sinkType, rust::Str worker, rust::Str sinkConfig, rust::Str parserConfig);

struct SplitConfig
{
    Schema<LiteralConfigValue, Ordered> optimizer;
    Schema<LiteralConfigValue, Ordered> worker;
};

/// Splits options into those under `optimizer` and all others, which belong to the worker.
SplitConfig splitOptimizerConfig(const Schema<LiteralConfigValue, Ordered>& literals);

/// Renders one option as it is written in a SET clause:
/// `'4' AS "worker"."query_engine"."number_of_worker_threads"`.
std::string literalToSql(const LiteralConfigValue& literal);

}
