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

#include <Rewriter/ClassifiedStatement.hpp>

#include <AntlrSQLParser.h>

#include <memory>
#include <optional>
#include <regex>
#include <utility>
#include <variant>

#include <Model/ParsedTestFile.hpp>
#include <Rewriter/SqlParse.hpp>
#include <Util/Overloaded.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace
{

/// Binds attached data only to a physical source.
/// The test file format allows an ATTACH after any CREATE, because the parser matches line prefixes and never reads the statement.
CreateDeclaration classify(const SqlParse& parse, CreateStatement create)
{
    if (auto* physicalSource = findFirst<AntlrSQLParser::CreatePhysicalSourceDefinitionContext>(parse.tree()))
    {
        return PhysicalSourceDeclaration{.definition = physicalSource, .attached = std::move(create.attach)};
    }
    if (create.attach.has_value())
    {
        throw TestException("ATTACH supplies the data of a physical source, but this statement declares something else: {}", create.sql);
    }

    if (auto* logicalSource = findFirst<AntlrSQLParser::CreateLogicalSourceDefinitionContext>(parse.tree()))
    {
        return LogicalSourceDeclaration{.definition = logicalSource};
    }
    if (auto* sink = findFirst<AntlrSQLParser::CreateSinkDefinitionContext>(parse.tree()))
    {
        return SinkDeclaration{.definition = sink};
    }
    if (auto* model = findFirst<AntlrSQLParser::CreateModelDefinitionContext>(parse.tree()))
    {
        return ModelDeclaration{.definition = model};
    }
    throw TestException("Unsupported CREATE statement: {}", create.sql);
}

/// `CREATE QUERY SOURCE FOR <logical source> AS <query>`, or nullopt for any other CREATE.
std::optional<QuerySourceDeclaration> classifyQuerySource(const CreateStatement& create)
{
    static const std::regex QuerySource{
        R"(^\s*CREATE\s+QUERY\s+SOURCE\s+FOR\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_]*)\s+AS\s+([\s\S]*\S)\s*;\s*$)", std::regex::icase};
    std::smatch match;
    if (not std::regex_match(create.sql, match, QuerySource))
    {
        return std::nullopt;
    }
    if (create.attach.has_value())
    {
        throw TestException("ATTACH supplies the data of a physical source, but this statement declares a query source: {}", create.sql);
    }
    return QuerySourceDeclaration{.logicalSource = match[1].str(), .query = match[2].str()};
}
}

ClassifiedTestFile classifyStatements(ParsedTestFile testFile)
{
    ClassifiedTestFile classified;
    for (auto& statement : testFile.statements)
    {
        std::visit(
            Overloaded{
                [&](CreateStatement&& create)
                {
                    if (auto querySource = classifyQuerySource(create))
                    {
                        classified.setup.push_back(ClassifiedCreate{.parse = nullptr, .declaration = std::move(*querySource)});
                        return;
                    }
                    auto parse = std::make_unique<SqlParse>(create.sql);
                    auto declaration = classify(*parse, std::move(create));
                    classified.setup.push_back(ClassifiedCreate{.parse = std::move(parse), .declaration = std::move(declaration)});
                },
                [&](SelectStatement&& query) { classified.testCases.emplace_back(std::move(query)); },
                [&](DifferentialStatement&& block) { classified.testCases.emplace_back(std::move(block)); },
                [&](ExplainStatement&& explain)
                {
                    classified.containsExplain = true;
                    classified.testCases.emplace_back(std::move(explain));
                }},
            std::move(statement));
    }
    return classified;
}

}
