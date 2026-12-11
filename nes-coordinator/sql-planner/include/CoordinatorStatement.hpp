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
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <variant>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <CatalogConfig.hpp>
#include <InputFormatterDescriptor.hpp>
#include <Model.hpp>

/// One struct per coordinator statement.
/// The planner fills one and sends it to the coordinator as JSON, with the tag next to the fields:
///     DROP SINK WHERE NAME = 'mySink'  ->  {"tag": "DropSink", "name": "MYSINK"}
/// Every tag and field name must match the statement types in `nes-coordinator/model/src`, which read each field in camelCase.
/// In a DROP or SHOW, an optional field is a filter, and an unset filter is not applied.
/// A statement without any filter therefore selects every entry:
///     DROP SINK ALL  ->  {"tag": "DropSink", "name": null}
namespace NES
{

struct PlannedCreateLogicalSource
{
    std::string_view tag = "CreateLogicalSource";
    Identifier name;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    bool ifNotExists;
};

/// A JSON object with string values.
using ConfigObject = std::unordered_map<std::string, std::string>;

struct PlannedCreatePhysicalSource
{
    std::string_view tag = "CreatePhysicalSource";
    Identifier logicalSource;
    std::string hostAddr;
    Identifier sourceType;
    CatalogConfig::ResolvedSourceOptions sourceConfig;
    InputFormatterDescriptor parserConfig;
    bool ifNotExists;
};

struct PlannedCreateSink
{
    std::string_view tag = "CreateSink";
    Identifier name;
    std::string hostAddr;
    Identifier sinkType;
    Schema<UnqualifiedUnboundField, Ordered> schema;
    CatalogConfig::ResolvedSinkOptions config;
    bool ifNotExists;
};

struct PlannedCreateWorker
{
    std::string_view tag = "CreateWorker";
    std::string hostAddr;
    std::string dataAddr;
    std::optional<int32_t> maxOperators;
    std::vector<std::string> peers;
    ConfigObject config;
    bool ifNotExists;
};

struct PlannedDropLogicalSource
{
    std::string_view tag = "DropLogicalSource";
    std::optional<Identifier> name;
};

struct PlannedDropPhysicalSource
{
    std::string_view tag = "DropPhysicalSource";
    std::optional<PhysicalSourceId> id;
    std::optional<Identifier> logicalSource;
};

struct PlannedDropSink
{
    std::string_view tag = "DropSink";
    std::optional<Identifier> name;
};

struct QueryFilters
{
    std::optional<std::vector<QueryId>> ids;
    std::optional<Identifier> name;
};

struct PlannedDropQuery
{
    std::string_view tag = "DropQuery";
    QueryFilters filters;
};

struct PlannedStopQuery
{
    std::string_view tag = "StopQuery";
    QueryFilters filters;
};

struct PlannedDropWorker
{
    std::string_view tag = "DropWorker";
    std::string hostAddr;
};

struct PlannedCreateQuery
{
    std::string_view tag = "CreateQuery";
    std::optional<Identifier> name;
    std::string sql;
    std::vector<PhysicalSourceId> sourceIds;
    std::vector<SinkId> sinkIds;
    bool ifNotExists;
};

struct PlannedExplainQuery
{
    std::string_view tag = "ExplainQuery";
    std::string explanation;
};

struct PlannedShowLogicalSources
{
    std::string_view tag = "GetLogicalSource";
    std::optional<Identifier> name;
};

struct PlannedShowPhysicalSources
{
    std::string_view tag = "GetPhysicalSource";
    std::optional<PhysicalSourceId> id;
    std::optional<Identifier> logicalSource;
};

struct PlannedShowSinks
{
    std::string_view tag = "GetSink";
    std::optional<Identifier> name;
};

struct PlannedShowQueries
{
    std::string_view tag = "GetQuery";
    std::optional<std::vector<QueryId>> ids;
    std::optional<Identifier> name;
};

struct PlannedShowWorkers
{
    std::string_view tag = "GetWorker";
    std::optional<std::string> hostAddr;
    std::string desiredState{"Active"};
};

/// The coordinator requests the version from the workers, because it is not in the catalog.
struct PlannedShowVersion
{
    std::string_view tag = "GetWorkerVersion";
    std::optional<std::string> hostAddr;
};

struct PlannedCreateModel
{
    std::string_view tag = "CreateMlModel";
    std::string name;
    std::string path;
    ImportedModel imported;
    Schema<UnqualifiedUnboundField, Ordered> inputSchema;
    Schema<UnqualifiedUnboundField, Ordered> outputSchema;
    bool ifNotExists;
};

struct PlannedShowModels
{
    std::string_view tag = "GetMlModel";
    std::optional<std::string> name;
};

struct PlannedDropModel
{
    std::string_view tag = "DropMlModel";
    std::optional<std::string> name;
};

/// One option of an input formatter type. 'defaultValue' is empty for an option without a default.
struct InputFormatterOption
{
    std::string type;
    std::string option;
    std::optional<std::string> defaultValue;
    std::string description;
};

/// The input formatter types are built into the system, so the planner lists them from its registry and the catalog holds none.
struct PlannedShowInputFormatters
{
    std::string_view tag = "GetInputFormatter";
    std::vector<InputFormatterOption> options;
};

/// The JSON field `tag` identifies the statement.
using CoordinatorStatement = std::variant<
    PlannedCreateLogicalSource,
    PlannedShowLogicalSources,
    PlannedDropLogicalSource,
    PlannedCreatePhysicalSource,
    PlannedShowPhysicalSources,
    PlannedDropPhysicalSource,
    PlannedCreateSink,
    PlannedShowSinks,
    PlannedDropSink,
    PlannedCreateQuery,
    PlannedExplainQuery,
    PlannedShowQueries,
    PlannedDropQuery,
    PlannedStopQuery,
    PlannedCreateWorker,
    PlannedShowWorkers,
    PlannedShowVersion,
    PlannedDropWorker,
    PlannedCreateModel,
    PlannedShowModels,
    PlannedDropModel,
    PlannedShowInputFormatters>;

}
