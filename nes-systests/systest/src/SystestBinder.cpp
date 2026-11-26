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

#include <SystestBinder.hpp>

#include <expected>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <memory>
#include <optional>
#include <ranges>
#include <regex>
#include <span>
#include <string>
#include <utility>
#include <variant>
#include <vector>

#include <fmt/format.h>

#include <Calcite/CalcitePlanner.hpp>
#include <Config/Config.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Model/Expectation.hpp>
#include <Model/RunnableTestFile.hpp>
#include <Rewriter/Constants.hpp>
#include <SQLQueryParser/AntlrSQLQueryParser.hpp>
#include <SQLQueryParser/StatementBinder.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Statements/StatementHandler.hpp>
#include <Util/Overloaded.hpp>
#include <Util/Pointers.hpp>
#include <Util/Strings.hpp>
#include <ErrorHandling.hpp>
#include <ModelCatalog.hpp>
#include <QueryId.hpp>
#include <Calcite/QueryOptimizerConfiguration.hpp>
#include <WorkerCatalog.hpp>

namespace NES
{
namespace
{

/// The schema of the file that a checksum sink writes, different from the schema of the rows.
/// Function-local static, because the schema resolves data types through a registry that plugins populate at startup.
const Schema<UnqualifiedUnboundField, Ordered>& getChecksumSchema()
{
    static const Schema<UnqualifiedUnboundField, Ordered> ChecksumSchema{std::vector{
        UnqualifiedUnboundField{Identifier::parse("COUNT"), DataTypeProvider::provideDataType(DataType::Type::UINT64)},
        UnqualifiedUnboundField{Identifier::parse("CHECKSUM"), DataTypeProvider::provideDataType(DataType::Type::UINT64)}}};
    return ChecksumSchema;
}

template <typename T>
void throwOnError(std::expected<T, Exception> result)
{
    if (not result.has_value())
    {
        throw std::move(result).error();
    }
}

}

struct SystestBinder::Impl
{
    explicit Impl(const SystestConfiguration& config)
        : optimizer{config.queryOptimizerConfig}
        , dumpPlansDir{config.dumpPlansDir}
        , sourceCatalog{std::make_shared<SourceCatalog>()}
        , sinkCatalog{std::make_shared<SinkCatalog>()}
        , modelCatalog{std::make_shared<ModelCatalog>()}
        , workerCatalog{std::make_shared<WorkerCatalog>()}
        , sourceHandler{sourceCatalog, RequireHostConfig{}}
        , sinkHandler{sinkCatalog, RequireHostConfig{}}
        , modelHandler{modelCatalog}
        , statementBinder{sourceCatalog}
    {
        for (const auto& [host, data, maxOperators, downstream, workerConfig] : config.clusterConfig.workers)
        {
            workerCatalog->addWorker(host, data, maxOperators, downstream, workerConfig);
        }
    }

    /// Id includes the partition key: partitions repeat query numbers, and the coordinator rejects duplicate ids.
    [[nodiscard]] BoundTestFile bind(
        const std::span<const std::string> setupSql,
        const std::span<const RewrittenTestCase> testCases,
        const std::string& partitionKey,
        const QueryOptimizerConfiguration& optimizer,
        const OriginalNames* calciteSources)
    {
        this->optimizer = optimizer;
        this->calciteSources = calciteSources;
        BoundTestFile bound;
        for (const auto& sql : setupSql)
        {
            writeToCatalogs(sql);
        }

        bound.testCases.reserve(testCases.size());
        for (const auto& [action] : testCases)
        {
            try
            {
                bound.testCases.push_back(
                    std::visit(
                        Overloaded{
                            [&](const RewrittenQuery& query) { return bindQuery(query, partitionKey); },
                            [&](const RewrittenDifferential& block) { return bindDifferential(block, partitionKey); },
                            [&](const RewrittenExplain& explain) { return bindExplain(explain); }},
                        action));
            }
            catch (const Exception& exception)
            {
                bound.testCases.push_back({BoundStatement{.plan = std::unexpected{exception}, .explained = std::nullopt}});
            }
        }
        return bound;
    }

private:
    void writeToCatalogs(const std::string& sql)
    {
        /// `CREATE QUERY SOURCE FOR <logical source> AS <query>` (see QuerySourceDeclaration): the statement grammar does not
        /// cover the query, which Calcite plans.
        static const std::regex QuerySource{
            R"(^\s*CREATE\s+QUERY\s+SOURCE\s+FOR\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_]*)\s+AS\s+([\s\S]*\S)\s*$)", std::regex::icase};
        if (std::smatch match; std::regex_match(sql, match, QuerySource))
        {
            auto name = Identifier::tryParse(match[1].str());
            if (not name)
            {
                throw std::move(name).error();
            }
            throwOnError(sourceCatalog->addQuerySource(*name, match[2].str()));
            return;
        }
        const auto binding = bindStatement(sql);
        std::visit(
            Overloaded{
                [&](const CreateLogicalSourceStatement& statement) { throwOnError(sourceHandler(statement)); },
                [&](const CreatePhysicalSourceStatement& statement) { throwOnError(sourceHandler(statement)); },
                [&](const CreateSinkStatement& statement) { throwOnError(sinkHandler(statement)); },
                [&](const CreateModelStatement& statement) { throwOnError(modelHandler(statement)); },
                [&](const auto&) { throw UnsupportedQuery("a setup statement has to declare a source, a sink, or a model: {}", sql); }},
            binding);
    }

    [[nodiscard]] Statement bindStatement(const std::string& sql) const
    {
        const auto managedParser = AntlrSQLQueryParser::ManagedAntlrParser::create(sql);
        const auto parseResult = managedParser->parseSingle();
        if (not parseResult.has_value())
        {
            throw InvalidQuerySyntax(
                "failed to parse the statement \"{}\": {}", replaceAll(sql, "\n", " "), parseResult.error().what());
        }
        auto binding = statementBinder.bind(parseResult.value().get());
        if (not binding.has_value())
        {
            throw InvalidQuerySyntax("failed to bind the statement \"{}\": {}", replaceAll(sql, "\n", " "), binding.error());
        }
        return std::move(binding).value();
    }

    [[nodiscard]] std::vector<BoundStatement> bindQuery(const RewrittenQuery& query, const std::string& partitionKey) const
    {
        auto plan = optimizeInto(query.sql, fmt::format("{}:{}", partitionKey, query.id.getRawValue()));
        return {BoundStatement{.plan = std::move(plan), .explained = std::nullopt}};
    }

    /// A failed half fails the block, so the pair reports the first failure.
    [[nodiscard]] std::vector<BoundStatement> bindDifferential(const RewrittenDifferential& block, const std::string& partitionKey) const
    {
        auto first = optimizeInto(block.firstSql, fmt::format("{}:{}", partitionKey, block.firstId.getRawValue()));
        auto second = optimizeInto(block.secondSql, fmt::format("{}:{}-differential", partitionKey, block.firstId.getRawValue()));
        return {
            BoundStatement{.plan = std::move(first), .explained = std::nullopt},
            BoundStatement{.plan = std::move(second), .explained = std::nullopt}};
    }

    /// Computes an EXPLAIN here, because only this component holds the catalogs the planner needs.
    [[nodiscard]] std::vector<BoundStatement> bindExplain(const RewrittenExplain& explain) const
    {
        return {BoundStatement{
            .plan = std::unexpected{TestException("an EXPLAIN is not executed and has no plan")}, .explained = runExplain(explain.sql)}};
    }

    /// Plans a query with Calcite down to placed pipelines. The query id correlates the statement with its answer. A stored
    /// plan, `PLAN '<file>' INTO sink` (the rewriter made its path absolute), is bound to the catalogs instead of planned.
    [[nodiscard]] Calcite::PlannedPhysicalQuery plan(const std::string& sql, const std::string& queryId) const
    {
        static const std::unordered_map<std::string, std::string> AllSources;
        const auto [query, sinkClause] = Calcite::splitSink(sql);
        const auto& sourceNames = calciteSources != nullptr ? *calciteSources : AllSources;
        static const std::regex Plan{R"(^\s*PLAN\s+'([^']+)'\s*$)", std::regex::icase};
        if (std::smatch match; std::regex_match(query, match, Plan))
        {
            std::ifstream in(match[1].str());
            if (not in)
            {
                throw TestException("cannot read the stored plan {}", match[1].str());
            }
            const std::string json{std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
            return Calcite::bindStoredPlan(json, sinkClause, *sourceCatalog, *sinkCatalog, sourceNames, modelCatalog.get());
        }
        Calcite::setRequestLabel(queryId);
        auto planned = Calcite::planPhysical(
            query, sinkClause, *sourceCatalog, *sinkCatalog, *workerCatalog, sourceNames, modelCatalog.get(), optimizer);
        if (not dumpPlansDir.empty())
        {
            std::ofstream out(std::filesystem::path{dumpPlansDir} / fmt::format("{}.json", queryId));
            out << Calcite::storedPlan(query, sinkClause, planned) << '\n';
        }
        return planned;
    }

    [[nodiscard]] BoundPlan optimizeInto(const std::string& sql, const std::string& queryId) const
    {
        auto planned = plan(sql, queryId);
        auto schema = Sql::sameName(planned.sinkType, Sql::Checksum) ? getChecksumSchema() : std::move(planned.sinkInputSchema);
        /// The query runs under the test's query id.
        for (auto& part : planned.parts | std::views::values | std::views::join)
        {
            part.queryId = QueryId::createDistributed(DistributedQueryId{queryId});
        }
        return BoundPlan{.plan = std::move(planned.parts), .sinkOutputSchema = std::move(schema)};
    }

    [[nodiscard]] std::string runExplain(const std::string& sql) const
    {
        const auto binding = bindStatement(sql);
        const auto* explainStatement = std::get_if<ExplainQueryStatement>(&binding);
        if (explainStatement == nullptr)
        {
            throw UnsupportedQuery("expected an EXPLAIN statement, but got: \"{}\"", replaceAll(sql, "\n", " "));
        }
        return computeExplainOutput(*explainStatement, plan(explainStatement->sql, "explain"));
    }

    /// The optimizer configuration of the partition being bound (see bind).
    QueryOptimizerConfiguration optimizer;
    /// Where to write each query's plan (SystestConfiguration::dumpPlansDir), or empty.
    std::string dumpPlansDir;
    /// One catalog set for the whole run, which the rewriter's prefixing keeps collision-free.
    std::shared_ptr<SourceCatalog> sourceCatalog;
    /// Set while binding a `# calcite` file, see bind.
    const OriginalNames* calciteSources = nullptr;
    std::shared_ptr<SinkCatalog> sinkCatalog;
    std::shared_ptr<ModelCatalog> modelCatalog;
    SharedPtr<WorkerCatalog> workerCatalog;

    SourceStatementHandler sourceHandler;
    SinkStatementHandler sinkHandler;
    ModelStatementHandler modelHandler;
    StatementBinder statementBinder;
};

SystestBinder::SystestBinder(const SystestConfiguration& config) : impl{std::make_unique<Impl>(config)}
{
}

BoundTestFile SystestBinder::bind(
    const std::span<const std::string> setupSql,
    const std::span<const RewrittenTestCase> testCases,
    const std::string& partitionKey,
    const QueryOptimizerConfiguration& optimizer,
    const OriginalNames* calciteSources)
{
    return impl->bind(setupSql, testCases, partitionKey, optimizer, calciteSources);
}

SystestBinder::~SystestBinder() = default;

}
