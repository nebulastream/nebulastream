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

#include <SQLQueryParser/AntlrSQLQueryParser.hpp>

#include <expected>
#include <memory>
#include <ranges>
#include <string>
#include <string_view>
#include <vector>

#include <ANTLRInputStream.h>
#include <AntlrSQLLexer.h>
#include <AntlrSQLParser.h>
#include <BailErrorStrategy.h>
#include <BaseErrorListener.h>
#include <CommonTokenStream.h>
#include <Exceptions.h>
#include <Lexer.h>
#include <Parser.h>
#include <Recognizer.h>
#include <Token.h>
#include <AntlrSQLParser/AntlrSQLQueryPlanCreator.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Logger/Logger.hpp>
#include <fmt/format.h>
#include <misc/Interval.h>
#include <CommonParserFunctions.hpp>
#include <ErrorHandling.hpp>

namespace NES::AntlrSQLQueryParser
{

namespace
{
class ThrowingErrorListener final : public antlr4::BaseErrorListener
{
public:
    explicit ThrowingErrorListener(std::string_view query) : query(query) { }

private:
    void syntaxError(
        antlr4::Recognizer*, antlr4::Token*, size_t line, size_t charPositionInLine, const std::string& msg, std::exception_ptr) override
    {
        throw InvalidQuerySyntax(
            "Antlr exception during parsing: {} in {}", fmt::format("line {}:{} {}", line, charPositionInLine, msg), query);
    }

    std::string_view query;
};

/// Stops ANTLR from recovering and raises the exception without printing to std::cerr.
std::shared_ptr<antlr4::ANTLRErrorListener>
installErrorListenerAndHandler(std::string_view query, antlr4::Lexer& lexer, antlr4::Parser& parser)
{
    lexer.removeErrorListeners();
    parser.removeErrorListeners();
    auto listener = std::make_shared<ThrowingErrorListener>(query);
    lexer.addErrorListener(listener.get());
    parser.addErrorListener(listener.get());
    parser.setErrorHandler(std::make_shared<antlr4::BailErrorStrategy>());
    return listener;
}
}

LogicalPlan QueryBinder::bindLogicalQueryPlan(AntlrSQLParser::QueryContext* queryAst) const
{
    try
    {
        Parsers::AntlrSQLQueryPlanCreator queryPlanCreator{defaultConfigValues};
        antlr4::tree::ParseTreeWalker::DEFAULT.walk(&queryPlanCreator, queryAst);
        auto queryPlan = queryPlanCreator.getQueryPlan();
        NES_DEBUG("Created the following query from antlr AST: \n{}", queryPlan);
        return queryPlan;
    }
    catch (antlr4::RuntimeException& antlrException)
    {
        throw InvalidQuerySyntax("Antlr exception during parsing: {} in {}", antlrException.what(), queryAst->getText());
    }
}

LogicalPlan QueryBinder::createLogicalQueryPlanFromSQLString(std::string_view queryString) const
{
    try
    {
        antlr4::ANTLRInputStream input(queryString.data(), queryString.length());
        AntlrSQLLexer lexer(&input);
        antlr4::CommonTokenStream tokens(&lexer);
        AntlrSQLParser parser(&tokens);
        [[maybe_unused]] auto listener = installErrorListenerAndHandler(queryString, lexer, parser);
        auto* const tree = parser.singleStatement();
        auto* const statement = tree->statement();
        if (statement == nullptr || statement->query() == nullptr)
        {
            throw InvalidQuerySyntax("Expected a query statement in {}", queryString);
        }
        Parsers::AntlrSQLQueryPlanCreator queryPlanCreator{defaultConfigValues};
        antlr4::tree::ParseTreeWalker::DEFAULT.walk(&queryPlanCreator, statement->query());
        auto queryPlan = queryPlanCreator.getQueryPlan();
        queryPlan.setOriginalSql(std::string(queryString));
        NES_DEBUG("Created the following query from antlr AST: \n{}", queryPlan);
        return queryPlan;
    }
    catch (antlr4::RuntimeException& antlrException)
    {
        throw InvalidQuerySyntax("Antlr exception during parsing: {} in {}", antlrException.what(), queryString);
    }
}

Schema<UnqualifiedUnboundField, Ordered> bindSchemaDefinition(AntlrSQLParser::SchemaDefinitionContext* schemaDefinition)
{
    return bindSchema(schemaDefinition);
}

std::expected<std::vector<std::string>, Exception> splitStatements(const std::string_view sql)
{
    try
    {
        const auto parser = ManagedAntlrParser::create(sql);
        return parser->parseMultiple().transform(
            [](const auto& statements)
            {
                return statements
                    | std::views::transform(
                           [](const auto& statement)
                           {
                               const auto* const start = statement.get()->getStart();
                               const auto* const stop = statement.get()->getStop();
                               return start->getInputStream()->getText(
                                   antlr4::misc::Interval{start->getStartIndex(), stop->getStopIndex()});
                           })
                    | std::ranges::to<std::vector>();
            });
    }
    catch (const Exception& exception)
    {
        return std::unexpected{exception};
    }
}

std::shared_ptr<ManagedAntlrParser> ManagedAntlrParser::create(std::string_view input)
{
    return std::make_shared<ManagedAntlrParser>(Private{}, input);
}

ManagedAntlrParser::ManagedAntlrParser(Private, const std::string_view input)
    : inputStream{input.data(), input.length()}, lexer{&inputStream}, tokens{&lexer}, parser(&tokens), originalQuery(input)
{
    errorListener = installErrorListenerAndHandler(originalQuery, lexer, parser);
}

std::expected<ManagedAntlrParser::ManagedContext<AntlrSQLParser::StatementContext>, Exception> ManagedAntlrParser::parseSingle()
{
    try
    {
        AntlrSQLParser::TerminatedStatementContext* tree = parser.terminatedStatement();
        return ManagedContext{tree->statement(), shared_from_this()};
    }
    catch (antlr4::RuntimeException& antlrException)
    {
        return std::unexpected{InvalidQuerySyntax("Antlr exception during parsing: {} in {}", antlrException.what(), originalQuery)};
    }
}

std::expected<std::vector<ManagedAntlrParser::ManagedContext<AntlrSQLParser::StatementContext>>, Exception>
ManagedAntlrParser::parseMultiple()
{
    try
    {
        AntlrSQLParser::MultipleStatementsContext* tree = parser.multipleStatements();
        return tree->statement()
            | std::views::transform([this](auto statement) { return ManagedContext{statement, this->shared_from_this()}; })
            | std::ranges::to<std::vector>();
    }
    catch (antlr4::RuntimeException& antlrException)
    {
        return std::unexpected{InvalidQuerySyntax("Antlr exception during parsing: {} in {}", antlrException.what(), originalQuery)};
    }
}
}
