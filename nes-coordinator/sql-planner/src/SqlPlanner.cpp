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

#include <SqlPlanner.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <variant>
#include <vector>

#include <fmt/ostream.h>

#include <Configurations/ConfigField.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <SQLQueryParser/StatementBinder.hpp>
#include <Util/Overloaded.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Ranges.hpp>
#include <Catalog.hpp>
#include <CatalogConfig.hpp>
#include <CoordinatorStatement.hpp>
#include <ErrorHandling.hpp>
#include <Model.hpp>
#include <QueryOptimizerConfiguration.hpp>

namespace NES
{
namespace
{
/// An unset filter selects every query.
QueryFilters deriveQueryFilters(const QuerySelection& selection)
{
    return selection.getTarget()
        .transform(
            [](const std::variant<QueryId, Identifier>& target)
            {
                return std::visit(
                    Overloaded{
                        [](const QueryId id) { return QueryFilters{.ids = std::vector{id}, .name = std::nullopt}; },
                        [](const Identifier& name) { return QueryFilters{.ids = std::nullopt, .name = name}; }},
                    target);
            })
        .value_or(QueryFilters{.ids = std::nullopt, .name = std::nullopt});
}

/// The sections are always printed in the same order.
/// The plan is optimized once, so operator ids match across sections.
std::string computeExplainOutput(const ExplainQueryStatement& statement, const QueryOptimizer& optimizer)
{
    const auto formatPlan = [&](const LogicalPlan& plan) -> std::string
    {
        switch (statement.explainFormat)
        {
            case ExplainFormat::Visual: {
                std::stringstream stringstream;
                PlanRenderer<LogicalPlan, LogicalOperator>{stringstream, ExplainVerbosity::Short}.dump(plan);
                return stringstream.str();
            }
            case ExplainFormat::Text:
                return explain(plan, ExplainVerbosity::Short);
            case ExplainFormat::Verbose:
                return explain(plan, ExplainVerbosity::Debug);
        }
        std::unreachable();
    };

    std::stringstream explainMessage;
    const auto globalPlan = optimizer.optimize(statement.plan);
    const auto decomposedPlans = optimizer.place(globalPlan);

    if (statement.explainStages.contains(ExplainStage::Logical))
    {
        fmt::println(explainMessage, "== Initial Logical Plan ==\n{}", formatPlan(statement.plan));
    }

    if (statement.explainStages.contains(ExplainStage::Optimized))
    {
        fmt::println(explainMessage, "== Optimized Global Plan ==\n{}", formatPlan(globalPlan));
    }

    if (statement.explainStages.contains(ExplainStage::Distributed))
    {
        fmt::println(explainMessage, "== Decomposed Plans ==");
        /// The placement result is stored in an unordered map.
        /// Sort by host for deterministic output.
        auto sortedWorkerPlans = std::ranges::to<std::vector>(
            decomposedPlans | std::views::transform([](const auto& entry) { return std::addressof(entry); }));
        std::ranges::sort(sortedWorkerPlans, {}, [](const auto* entry) -> const auto& { return entry->first; });
        for (const auto* entry : sortedWorkerPlans)
        {
            const auto& [worker, plans] = *entry;
            fmt::println(explainMessage, "-- {} plan(s) on {} --", plans.size(), worker.getRawValue());
            for (const auto& [index, plan] : plans | views::enumerate)
            {
                fmt::println(explainMessage, "{}:\n{}\n", index, formatPlan(plan));
            }
        }
    }

    return explainMessage.str();
}
}

SqlPlanner::SqlPlanner(
    const std::shared_ptr<Catalog>& catalog, QueryOptimizerConfiguration optimizerConfig, std::optional<Host> defaultHost)
    : binder{defaultHost.has_value()
                 ? Schema<ConfigFieldDefault, Ordered>{
                       {QualifiedIdentifier::parse("SOURCE.HOST"), ConfigLiteral{defaultHost->getRawValue()}},
                       {QualifiedIdentifier::parse("SINK.HOST"), ConfigLiteral{defaultHost->getRawValue()}}}
                 : Schema<ConfigFieldDefault, Ordered>{}}
    , catalog{catalog}
    , optimizer{std::move(optimizerConfig), catalog}
{
}

PlanOutput SqlPlanner::plan(const std::string_view sql) const
{
    auto boundStatement = unwrapOrThrow(binder.parseAndBindSingle(sql));
    std::optional<LogicalPlan> globalPlan;

    auto statement = std::visit(
        Overloaded{
            [&](const QueryStatement& stmt) -> CoordinatorStatement
            {
                /// Optimizing an existing query again would register its inline sources and sinks twice.
                if (!stmt.ifNotExists || !stmt.name || !catalog->containsQuery(*stmt.name))
                {
                    globalPlan = optimizer.optimize(stmt.plan);
                }
                return PlannedCreateQuery{.name = stmt.name, .sql = std::string{sql}, .ifNotExists = stmt.ifNotExists};
            },
            [this](const ExplainQueryStatement& stmt) -> CoordinatorStatement
            { return PlannedExplainQuery{.explanation = computeExplainOutput(stmt, optimizer)}; },

            [](const CreateLogicalSourceStatement& stmt) -> CoordinatorStatement
            { return PlannedCreateLogicalSource{.name = stmt.name, .schema = stmt.schema, .ifNotExists = stmt.ifNotExists}; },
            [](CreatePhysicalSourceStatement&& stmt) -> CoordinatorStatement
            {
                return PlannedCreatePhysicalSource{
                    .logicalSource = std::move(stmt.logicalSourceName),
                    .hostAddr = stmt.generalSourceConfig.host.getRawValue(),
                    .sourceType = stmt.pluginSourceConfig.getType(),
                    .sourceConfig
                    = {.maxInflightBuffers = stmt.generalSourceConfig.maxInflightBuffers,
                       .pluginSourceConfig = std::move(stmt.pluginSourceConfig)},
                    .parserConfig = std::move(stmt.pluginInputFormatterConfig),
                    .ifNotExists = stmt.ifNotExists,
                };
            },
            [](CreateSinkStatement&& stmt) -> CoordinatorStatement
            {
                return PlannedCreateSink{
                    .name = std::move(stmt.name),
                    .hostAddr = stmt.generalSinkConfig.host.getRawValue(),
                    .sinkType = stmt.pluginSinkConfig.getType(),
                    .schema = std::move(stmt.schema),
                    .config = CatalogConfig::ResolvedSinkOptions::create(
                        stmt.generalSinkConfig, std::move(stmt.pluginSinkConfig), std::move(stmt.outputFormatterDescriptor)),
                    .ifNotExists = stmt.ifNotExists,
                };
            },
            [](const CreateWorkerStatement& stmt) -> CoordinatorStatement
            {
                if (stmt.maxOperators.has_value() and *stmt.maxOperators > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
                {
                    throw InvalidStatement(
                        "MAX_OPERATORS is {}, but the largest supported value is {}",
                        *stmt.maxOperators,
                        std::numeric_limits<int32_t>::max());
                }
                return PlannedCreateWorker{
                    .hostAddr = stmt.host,
                    .dataAddr = stmt.dataAddress,
                    .maxOperators = stmt.maxOperators.transform([](const size_t value) { return static_cast<int32_t>(value); }),
                    .peers = stmt.downstream,
                    .config = stmt.config,
                    .ifNotExists = stmt.ifNotExists,
                };
            },
            [](const DropLogicalSourceStatement& stmt) -> CoordinatorStatement
            { return PlannedDropLogicalSource{.name = stmt.source.getTarget()}; },
            [](const DropPhysicalSourceStatement& stmt) -> CoordinatorStatement
            { return PlannedDropPhysicalSource{.id = stmt.id.getTarget(), .logicalSource = std::nullopt}; },
            [](const DropSinkStatement& stmt) -> CoordinatorStatement { return PlannedDropSink{.name = stmt.name.getTarget()}; },
            [](const DropQueryStatement& stmt) -> CoordinatorStatement
            { return PlannedDropQuery{.filters = deriveQueryFilters(stmt.queries)}; },
            [](const StopQueryStatement& stmt) -> CoordinatorStatement
            { return PlannedStopQuery{.filters = deriveQueryFilters(stmt.queries)}; },
            [](const DropWorkerStatement& smt) -> CoordinatorStatement { return PlannedDropWorker{.hostAddr = smt.host}; },
            [](const ShowLogicalSourcesStatement& stmt) -> CoordinatorStatement { return PlannedShowLogicalSources{.name = stmt.name}; },
            [](const ShowPhysicalSourcesStatement& stmt) -> CoordinatorStatement
            { return PlannedShowPhysicalSources{.id = stmt.id, .logicalSource = stmt.logicalSource}; },
            [](const ShowSinksStatement& stmt) -> CoordinatorStatement { return PlannedShowSinks{.name = stmt.name}; },
            [](const ShowQueriesStatement& stmt) -> CoordinatorStatement
            { return PlannedShowQueries{.ids = stmt.id.transform([](const QueryId id) { return std::vector{id}; }), .name = stmt.name}; },
            [](const ShowWorkersStatement& stmt) -> CoordinatorStatement { return PlannedShowWorkers{.hostAddr = stmt.host}; },
            [](const CreateModelStatement& stmt) -> CoordinatorStatement
            {
                const auto modelSchema = ModelSchema{.inputs = stmt.inputs, .outputs = stmt.outputs};
                const auto model = RegisteredModel::create(stmt.name, stmt.path, modelSchema);
                return PlannedCreateModel{
                    .name = model.getName(),
                    .path = model.getPath().string(),
                    .imported = model.getImported(),
                    .inputSchema = model.getSchema().inputs,
                    .outputSchema = model.getSchema().outputs,
                    .ifNotExists = stmt.ifNotExists,
                };
            },
            [](const ShowModelsStatement& stmt) -> CoordinatorStatement
            { return PlannedShowModels{.name = stmt.name.transform(&Identifier::asCanonicalString)}; },
            [](const DropModelStatement& stmt) -> CoordinatorStatement
            { return PlannedDropModel{.name = stmt.name.getTarget().transform(&Identifier::asCanonicalString)}; },
            [](const ShowVersionStatement& stmt) -> CoordinatorStatement { return PlannedShowVersion{.hostAddr = stmt.host}; },
        },
        std::move(boundStatement));

    return PlanOutput{.statement = std::move(statement), .globalPlan = std::move(globalPlan)};
}

QueryPlacement SqlPlanner::place(LogicalPlan globalPlan) const
{
    QueryPlacement placement;
    for (auto& [host, plans] : optimizer.place(std::move(globalPlan)))
    {
        for (auto& plan : plans)
        {
            /// The placement solver counts each occurrence, even when two operators are structurally equal.
            size_t numOperators = 0;
            for (const auto& op : BFSRange{plan.getRootOperators().at(0)})
            {
                if (const auto source = op.tryGetAs<SourceDescriptorLogicalOperator>())
                {
                    placement.sourceIds.push_back(source->get().getSourceDescriptor().getPhysicalSourceId());
                }
                else if (const auto sink = op.tryGetAs<SinkLogicalOperator>())
                {
                    if (const auto descriptor = sink->get().getSinkDescriptor())
                    {
                        placement.sinkIds.push_back(descriptor->getSinkId());
                    }
                }
                else
                {
                    ++numOperators;
                }
            }
            if (!std::in_range<int32_t>(numOperators))
            {
                throw PlacementFailure("Fragment operator count {} exceeds the supported range", numOperators);
            }
            placement.fragments.push_back({.host = host, .plan = std::move(plan), .numOperators = static_cast<int32_t>(numOperators)});
        }
    }
    return placement;
}

}
