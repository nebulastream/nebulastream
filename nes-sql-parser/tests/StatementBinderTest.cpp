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
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <tuple>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/AsOfJoinLogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/AnonymousSinkLogicalOperator.hpp>
#include <Operators/Sources/AnonymousSourceLogicalOperator.hpp>
#include <Operators/StreamTableJoinLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <SQLQueryParser/AntlrSQLQueryParser.hpp>
#include <SQLQueryParser/StatementBinder.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/FileSink.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/FileSourceConfig.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Statements/StatementHandler.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <ModelCatalog.hpp>
#include <QueryId.hpp>
#include <TCPSink.hpp>
#include <UdfBridgeRegistry.hpp>
#include <UdfDescriptor.hpp>

namespace NES
{
namespace
{

class StatementBinderTest : public Testing::BaseUnitTest
{
public:
    std::shared_ptr<SourceCatalog> sourceCatalog;
    std::shared_ptr<SinkCatalog> sinkCatalog;
    std::shared_ptr<StatementBinder> binder;
    std::shared_ptr<SourceStatementHandler> sourceStatementHandler;
    std::shared_ptr<SinkStatementHandler> sinkStatementHandler;
    std::shared_ptr<ModelStatementHandler> modelStatementHandler;

    /* Will be called before a test is executed. */
    static void SetUpTestSuite()
    {
        Logger::setupLogging("StatementBinderTest.log", LogLevel::LOG_DEBUG);
        NES_INFO("Setup StatementBinderTest test case.");
    }

    void SetUp() override
    {
        BaseUnitTest::SetUp();
        sourceCatalog = std::make_shared<SourceCatalog>();
        sinkCatalog = std::make_shared<SinkCatalog>();
        binder = std::make_shared<StatementBinder>(
            sourceCatalog,
            [](auto&& queryContext)
            { return AntlrSQLQueryParser::bindLogicalQueryPlan(std::forward<decltype(queryContext)>(queryContext)); });
        sourceStatementHandler = std::make_shared<SourceStatementHandler>(sourceCatalog, DefaultHost{"localhost:9090"});
        sinkStatementHandler = std::make_shared<SinkStatementHandler>(sinkCatalog, DefaultHost{"localhost:9090"});
        modelStatementHandler = std::make_shared<ModelStatementHandler>(std::make_shared<ModelCatalog>());
    }
};

///NOLINTBEGIN(bugprone-unchecked-optional-access)
TEST_F(StatementBinderTest, BindQuery)
{
    /// This test only checks that the input was detected as a query, for more detailed testing of the QueryBinder
    /// see the AntlrSQLQueryParserTest and the Systests
    /// In the future this will require setting up the source catalog correctly as well
    const std::string queryString = "SELECT a FROM inputStream WHERE b < UINT32(5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));
}

TEST_F(StatementBinderTest, BindQueryWithNegativeTypedFloatLiteralInWherePredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b > FLOAT64(-0.5) AND b < FLOAT64(0.5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B > -0.5 AND B < 0.5");
}

TEST_F(StatementBinderTest, BindQueryWithPositiveTypedFloatLiteralInWherePredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b < FLOAT64(+0.5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B < 0.5");
}

TEST_F(StatementBinderTest, BindQueryWithRawNumericLiterals)
{
    const std::string queryString = "SELECT a + 1 AS x FROM inputStream WHERE b < 256 AND c > -1 AND d < 1.5 INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B < 256 AND C > -1 AND D < 1.5");
}

TEST_F(StatementBinderTest, BindQueryWithRawStringAndBooleanLiterals)
{
    const std::string queryString
        = "SELECT 'hello' AS s, TRUE AS b, VARSIZED('world') AS explicit_s, BOOLEAN(FALSE) AS explicit_b FROM inputStream "
          "WHERE text == '123' AND flag == false AND FALSE == FALSE INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "TEXT = '123' AND FLAG = false AND FALSE = FALSE");
}

TEST_F(StatementBinderTest, BindQueryWithDoubleNegativeTypedFloatLiteralInWherePredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b < FLOAT64(- -0.5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B < 0.5");
}

TEST_F(StatementBinderTest, BindQueryWithUnaryMinusOnFieldInWherePredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE -b < FLOAT64(0.5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "-1 * B < 0.5");
}

TEST_F(StatementBinderTest, BindQueryWithBetweenPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b BETWEEN UINT32(1) AND UINT32(5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B >= 1 AND B <= 5");
}

TEST_F(StatementBinderTest, BindQueryWithNotBetweenPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b NOT BETWEEN UINT32(1) AND UINT32(5) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "NOT(B >= 1 AND B <= 5)");
}

TEST_F(StatementBinderTest, BindQueryWithInPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b IN (UINT32(1), UINT32(5), UINT32(8)) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B = 1 OR B = 5 OR B = 8");
}

TEST_F(StatementBinderTest, BindQueryWithNotInPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b NOT IN (UINT32(1), UINT32(5)) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "NOT(B = 1 OR B = 5)");
}

TEST_F(StatementBinderTest, BindQueryWithLogicalNotPredicateInConjunction)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b = UINT32(1) AND NOT(c = UINT32(2)) INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "B = 1 AND NOT(C = 2)");
}

TEST_F(StatementBinderTest, BindQueryWithIsNullPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b is NULL INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "ISNULL(B)");
}

TEST_F(StatementBinderTest, BindQueryWithIsNotNullPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b IS NOT NULL INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "NOT(ISNULL(B))");
}

TEST_F(StatementBinderTest, BindQueryWithIsNaNPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b is NaN INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "ISNAN(B)");
}

TEST_F(StatementBinderTest, BindQueryWithIsNotNaNPredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b IS NOT NAN INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;
    const auto selectionOperators = getOperatorByType<SelectionLogicalOperator>(plan);
    ASSERT_EQ(selectionOperators.size(), 1);

    const auto predicate = selectionOperators.front()->getPredicate().explain(ExplainVerbosity::Short);
    EXPECT_EQ(predicate, "NOT(ISNAN(B))");
}

TEST_F(StatementBinderTest, BindQueryWithUnsupportedIsTruePredicate)
{
    const std::string queryString = "SELECT a FROM inputStream WHERE b IS TRUE INTO outputStream";
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::UnsupportedQuery);
}

TEST_F(StatementBinderTest, Nullable)
{
    const std::string createLogicalSourceStatement
        = R"(CREATE LOGICAL SOURCE "testSource" ("attribute1" UINT32, "attribute2" VARSIZED NOT NULL))";
    const auto statement1 = binder->parseAndBindSingle(createLogicalSourceStatement);
    ASSERT_TRUE(statement1.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateLogicalSourceStatement>(*statement1));
    const auto createdSourceResult = sourceStatementHandler->apply(std::get<CreateLogicalSourceStatement>(*statement1));
    ASSERT_TRUE(createdSourceResult.has_value());
    const auto [actualSource] = createdSourceResult.value();
    auto expectedSchema = Schema<UnqualifiedUnboundField, Ordered>{
        UnqualifiedUnboundField{
            Identifier::parse("\"attribute1\""),
            DataTypeProvider::provideDataType(DataType::Type::UINT32, DataType::NULLABLE::IS_NULLABLE)},
        UnqualifiedUnboundField{
            Identifier::parse("\"attribute2\""),
            DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE)}};
    ASSERT_EQ(actualSource.getLogicalSourceName(), Identifier::parse("\"testSource\""));
    ASSERT_EQ(*actualSource.getSchema(), expectedSchema);
}

TEST_F(StatementBinderTest, AnonymousSinkQuery)
{
    const std::string query = "SELECT id, text \n"
                              "FROM input\n"
                              "INTO FILE(\n"
                              "'out.csv' AS \"SINK\".FILE_PATH,\n"
                              "'CSV' as \"SINK\".OUTPUT_FORMAT,\n"
                              "SCHEMA(id UINT64, text VARSIZED) AS \"SINK\".\"SCHEMA\")\n";
    const auto statement = binder->parseAndBindSingle(query);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;

    const auto anonymousSinkOperatorList = getOperatorByType<AnonymousSinkLogicalOperator>(plan);
    ASSERT_EQ(1, anonymousSinkOperatorList.size());

    const auto& anonymousSinkOperator = anonymousSinkOperatorList.at(0);

    ASSERT_EQ(Identifier::parse("FILE"), anonymousSinkOperator->getSinkType());

    const std::unordered_map<Identifier, std::string> expectedSinkConfig
        = {{Identifier::parse("file_path"), "out.csv"}, {Identifier::parse("output_format"), "CSV"}};
    ASSERT_EQ(expectedSinkConfig, anonymousSinkOperator->getSinkConfig());

    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{
            Identifier::parse("ID"), DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE)},
        UnqualifiedUnboundField{
            Identifier::parse("TEXT"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE)}};
    ASSERT_EQ(schema, anonymousSinkOperator->getTargetSchema());
}

TEST_F(StatementBinderTest, BindDropFunction)
{
    const auto statement = binder->parseAndBindSingle("DROP FUNCTION WHERE name = 'to_euro'");
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<DropFunctionStatement>(*statement));
    EXPECT_EQ(std::get<DropFunctionStatement>(*statement).name, "to_euro");
}

TEST_F(StatementBinderTest, BindShowFunctions)
{
    const auto statement = binder->parseAndBindSingle("SHOW FUNCTIONS");
    ASSERT_TRUE(statement.has_value());
    EXPECT_TRUE(std::holds_alternative<ShowFunctionsStatement>(*statement));
}

/// The Python bridges are registered by nes-python-udf, so tests that bind them only run in builds that ship them.
namespace
{
constexpr auto InlineBridge = "PythonInline";
constexpr auto InProcessBridge = "PythonInProcess";

bool isUdfBridgeShipped(const std::string& bridge)
{
    return UdfBridgeRegistry::instance().contains(bridge);
}
}

TEST_F(StatementBinderTest, BindCreateFunction)
{
    if (!isUdfBridgeShipped(InProcessBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InProcessBridge << " is not part of this build";
    }
    const std::string statementString = "CREATE FUNCTION to_euro (amount FLOAT64, ccy VARSIZED) RETURNS FLOAT64 "
                                        "ENTRYPOINT 'currency.to_euro'";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<CreateFunctionStatement>(*statement));

    const auto& create = std::get<CreateFunctionStatement>(*statement);
    /// Unquoted identifiers are upper-folded by the parser (as is the call site), so the name is normalized.
    EXPECT_EQ(create.name, "TO_EURO");
    EXPECT_EQ(create.language, UdfLanguage::Python);
    EXPECT_EQ(create.execution, UdfExecution::InProcess);
    EXPECT_EQ(create.path, resolveUdfBridgeLibraryPath(UdfLanguage::Python, UdfExecution::InProcess).string());
    EXPECT_EQ(create.entrypoint, "currency.to_euro");
    ASSERT_EQ(create.argTypes.size(), 2U);
    EXPECT_EQ(create.argTypes.at(0).type, DataType::Type::FLOAT64);
    EXPECT_EQ(create.argTypes.at(1).type, DataType::Type::VARSIZED);
    EXPECT_EQ(create.returnType.type, DataType::Type::FLOAT64);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithExplicitLanguageAndExecution)
{
    if (!isUdfBridgeShipped(InProcessBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InProcessBridge << " is not part of this build";
    }
    const std::string statementString = "CREATE FUNCTION add_py (a INT64, b INT64) RETURNS INT64 "
                                        "LANGUAGE python EXECUTION in_process ENTRYPOINT 'currency.add'";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto& create = std::get<CreateFunctionStatement>(*statement);
    EXPECT_EQ(create.language, UdfLanguage::Python);
    EXPECT_EQ(create.execution, UdfExecution::InProcess);
}

TEST_F(StatementBinderTest, BindCreateFunctionInline)
{
    if (!isUdfBridgeShipped(InlineBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InlineBridge << " is not part of this build";
    }
    const std::string statementString = "CREATE FUNCTION discount (price FLOAT64) RETURNS FLOAT64 "
                                        "EXECUTION INLINE ENTRYPOINT 'discount.apply_discount'";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<CreateFunctionStatement>(*statement));

    const auto& create = std::get<CreateFunctionStatement>(*statement);
    EXPECT_EQ(create.execution, UdfExecution::Inline);
    EXPECT_TRUE(create.path.empty());
    EXPECT_EQ(create.entrypoint, "discount.apply_discount");
}

TEST_F(StatementBinderTest, BindCreateFunctionReturnsTable)
{
    if (!isUdfBridgeShipped(InlineBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InlineBridge << " is not part of this build";
    }
    const auto statement = binder->parseAndBindSingle(
        "CREATE FUNCTION split_words (text VARSIZED NOT NULL) RETURNS TABLE (word VARSIZED NOT NULL, position INT64) "
        "EXECUTION INLINE ENTRYPOINT 'm.split_words'");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto& create = std::get<CreateFunctionStatement>(*statement);
    EXPECT_EQ(create.returnType.type, DataType::Type::UNDEFINED);
    EXPECT_EQ(create.argNames, std::vector<std::string>{"text"});
    ASSERT_EQ(create.returnColumns.size(), 2);
    EXPECT_EQ(create.returnColumns.at(0).name, "word");
    EXPECT_EQ(create.returnColumns.at(0).type, (DataType{DataType::Type::VARSIZED, DataType::NULLABLE::NOT_NULLABLE}));
    EXPECT_EQ(create.returnColumns.at(1).name, "position");
    EXPECT_TRUE(create.returnColumns.at(1).type.nullable);
}

TEST_F(StatementBinderTest, BindCreateFunctionInlineWithCompiler)
{
    if (!isUdfBridgeShipped(InlineBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InlineBridge << " is not part of this build";
    }
    const auto numba
        = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE COMPILER numba ENTRYPOINT 'm.f'");
    ASSERT_TRUE(numba.has_value()) << numba.error().what();
    EXPECT_EQ(std::get<CreateFunctionStatement>(*numba).compiler, "Numba");
    const auto codon = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE ENTRYPOINT 'm.f'");
    ASSERT_TRUE(codon.has_value()) << codon.error().what();
    EXPECT_EQ(std::get<CreateFunctionStatement>(*codon).compiler, "Codon");
    EXPECT_FALSE(std::get<CreateFunctionStatement>(*codon).pythonCompat);
}

TEST_F(StatementBinderTest, BindCreateFunctionInlineWithPythonCompat)
{
    if (!isUdfBridgeShipped(InlineBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InlineBridge << " is not part of this build";
    }
    const auto codon = binder->parseAndBindSingle(
        "CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE COMPILER CODON PYTHON_COMPAT ENTRYPOINT 'm.f'");
    ASSERT_TRUE(codon.has_value()) << codon.error().what();
    EXPECT_EQ(std::get<CreateFunctionStatement>(*codon).compiler, "Codon");
    EXPECT_TRUE(std::get<CreateFunctionStatement>(*codon).pythonCompat);
    const auto numba = binder->parseAndBindSingle(
        "CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE COMPILER NUMBA PYTHON_COMPAT ENTRYPOINT 'm.f'");
    ASSERT_FALSE(numba.has_value());
    EXPECT_EQ(numba.error().code(), ErrorCode::InvalidStatement);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithCompilerOutsideInlineThrows)
{
    const auto unknown
        = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE COMPILER gcc ENTRYPOINT 'm.f'");
    ASSERT_FALSE(unknown.has_value());
    EXPECT_EQ(unknown.error().code(), ErrorCode::InvalidStatement);
    const auto outside
        = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION IN_PROCESS COMPILER numba ENTRYPOINT 'm.f'");
    ASSERT_FALSE(outside.has_value());
    EXPECT_EQ(outside.error().code(), ErrorCode::InvalidStatement);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithUnknownExecutionThrows)
{
    const auto statement = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION sidecar ENTRYPOINT 'm.f'");
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::InvalidStatement);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithUnknownLanguageThrows)
{
    const auto statement = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 LANGUAGE cobol ENTRYPOINT 'm.f'");
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::UnsupportedUdfLanguage);
}

TEST_F(StatementBinderTest, BindCreateFunctionOutOfProcess)
{
    if (!isUdfBridgeShipped("PythonOutOfProcess"))
    {
        GTEST_SKIP() << "This build ships no UDF bridge";
    }
    const auto statement
        = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION OUT_OF_PROCESS ENTRYPOINT 'm.f'");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto& create = std::get<CreateFunctionStatement>(*statement);
    EXPECT_EQ(create.execution, UdfExecution::OutOfProcess);
    EXPECT_TRUE(create.path.empty());
}

TEST_F(StatementBinderTest, BindCreateFunctionWithBytesArguments)
{
    if (!isUdfBridgeShipped("PythonOutOfProcess"))
    {
        GTEST_SKIP() << "This build ships no UDF bridge";
    }
    const auto statement = binder->parseAndBindSingle(
        "CREATE FUNCTION f (a VARSIZED BYTES, b VARSIZED, c CHAR bytes, d INT64) RETURNS INT64 EXECUTION OUT_OF_PROCESS ENTRYPOINT 'm.f'");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto& create = std::get<CreateFunctionStatement>(*statement);
    ASSERT_EQ(create.argTypes.size(), 4U);
    EXPECT_EQ(create.bytesArguments, (std::vector<uint64_t>{0, 2}));
}

TEST_F(StatementBinderTest, BindCreateFunctionWithBytesOnANumberThrows)
{
    if (!isUdfBridgeShipped("PythonOutOfProcess"))
    {
        GTEST_SKIP() << "This build ships no UDF bridge";
    }
    const auto statement
        = binder->parseAndBindSingle("CREATE FUNCTION f (a INT64 BYTES) RETURNS INT64 EXECUTION OUT_OF_PROCESS ENTRYPOINT 'm.f'");
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::InvalidStatement);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithUnknownArgumentMarkerThrows)
{
    if (!isUdfBridgeShipped("PythonOutOfProcess"))
    {
        GTEST_SKIP() << "This build ships no UDF bridge";
    }
    const auto statement
        = binder->parseAndBindSingle("CREATE FUNCTION f (a VARSIZED RAW) RETURNS INT64 EXECUTION OUT_OF_PROCESS ENTRYPOINT 'm.f'");
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::InvalidStatement);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithoutPythonUdfsThrows)
{
    if (!UdfBridgeRegistry::instance().getRegisteredNames().empty())
    {
        GTEST_SKIP() << "This build ships Python UDF bridges";
    }
    const std::string statementString = "CREATE FUNCTION f (a INT64) RETURNS INT64 ENTRYPOINT 'm.f'";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::PythonUdfsNotEnabled);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithBodyKeepsParameterNamesAndBody)
{
    if (!isUdfBridgeShipped(InlineBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InlineBridge << " is not part of this build";
    }
    const std::string statementString = R"(CREATE FUNCTION f (leftValue INT64, b INT64) RETURNS INT64 EXECUTION INLINE AS $python$
    return leftValue + b
$python$)";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto& create = std::get<CreateFunctionStatement>(*statement);
    EXPECT_EQ(create.execution, UdfExecution::Inline);
    EXPECT_TRUE(create.entrypoint.empty());
    ASSERT_TRUE(create.source.has_value());
    EXPECT_EQ(create.source->parameterNames, (std::vector<std::string>{"leftValue", "b"}));
    EXPECT_EQ(create.source->body, "\n    return leftValue + b\n");
}

TEST_F(StatementBinderTest, BindCreateFunctionWithBodyWithoutPythonUdfsThrows)
{
    if (!UdfBridgeRegistry::instance().getRegisteredNames().empty())
    {
        GTEST_SKIP() << "This build ships Python UDF bridges";
    }
    const std::string statementString = "CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE AS $python$ return a $python$";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_FALSE(statement.has_value());
    ASSERT_EQ(statement.error().code(), ErrorCode::PythonUdfsNotEnabled);
}

TEST_F(StatementBinderTest, BindCreateFunctionWithFromDoesNotParse)
{
    EXPECT_FALSE(binder->parseAndBindSingle("CREATE FUNCTION f (a INT64) RETURNS INT64 FROM '/opt/x.so' ENTRYPOINT 'm.f'").has_value());
}

TEST_F(StatementBinderTest, BindCreateFunctionWithBodyAndEntrypointDoesNotParse)
{
    const std::string statementString
        = "CREATE FUNCTION f (a INT64) RETURNS INT64 EXECUTION INLINE ENTRYPOINT 'm.f' AS $python$ return a $python$";
    EXPECT_FALSE(binder->parseAndBindSingle(statementString).has_value());
}

TEST_F(StatementBinderTest, AnonymousSourceQuery)
{
    const std::string query = "SELECT id, text \n"
                              "FROM File(\n"
                              "'input.csv' AS \"SOURCE\".FILE_PATH,\n"
                              "'CSV' AS INPUT_FORMATTER.\"TYPE\",\n"
                              "SCHEMA(id UINT64, text VARSIZED) AS \"SOURCE\".\"SCHEMA\")\n"
                              "INTO output\n";
    const auto statement = binder->parseAndBindSingle(query);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;

    const auto anonymousSourceOperatorList = getOperatorByType<AnonymousSourceLogicalOperator>(plan);
    ASSERT_EQ(1, anonymousSourceOperatorList.size());

    const auto& anonymousSourceOperator = anonymousSourceOperatorList.at(0);

    ASSERT_EQ(Identifier::parse("FILE"), anonymousSourceOperator->getSourceType());

    const std::unordered_map<Identifier, std::string> expectedSourceConfig = {{Identifier::parse("file_path"), "'input.csv'"}};
    ASSERT_EQ(expectedSourceConfig, anonymousSourceOperator->getSourceConfig());

    const std::unordered_map<Identifier, std::string> expectedParserConfig = {{Identifier::parse("type"), "CSV"}};
    ASSERT_EQ(expectedParserConfig, anonymousSourceOperator->getParserConfig());

    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{
            Identifier::parse("ID"), DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE)},
        UnqualifiedUnboundField{
            Identifier::parse("TEXT"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE)}};
    ASSERT_EQ(schema, anonymousSourceOperator->getSourceSchema());
}

TEST_F(StatementBinderTest, AnonymousMQTTSourceAcceptsEmptyMessageDelimiter)
{
    const auto statement = binder->parseAndBindSingle(R"(
        SELECT * FROM MQTT(
            'worker-1:8080' AS "SOURCE".HOST,
            'mqtt-source-test' AS "SOURCE".TOPIC,
            'mqtt-broker' AS "SOURCE".SERVER_URI,
            100 AS "SOURCE".FLUSH_INTERVAL_MS,
            '' AS "SOURCE".IMPLICIT_MESSAGE_DELIMITER,
            'CSV' AS INPUT_FORMATTER."TYPE",
            SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA") INTO output)");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto sources = getOperatorByType<AnonymousSourceLogicalOperator>(std::get<QueryStatement>(*statement).plan);
    ASSERT_EQ(sources.size(), 1);
    const auto& source = sources.front();
    auto sourceConfig = source->getSourceConfig();
    const auto host = Host{sourceConfig.at(Identifier::parse("HOST"))};
    sourceConfig.erase(Identifier::parse("HOST"));
    const auto descriptor = sourceCatalog->getAnonymousSource(
        source->getSourceType(), source->getSourceSchema(), host, source->getParserConfig(), sourceConfig);
    ASSERT_TRUE(descriptor.has_value());
    EXPECT_EQ(descriptor->getSourceType(), Identifier::parse("MQTT"));
}

TEST_F(StatementBinderTest, PhysicalSourcePreservesStringConfigLiterals)
{
    const auto logical = sourceCatalog->addLogicalSource(
        Identifier::parse("input"),
        Schema<UnqualifiedUnboundField, Ordered>{UnqualifiedUnboundField{Identifier::parse("id"), DataType::Type::UINT64}});
    ASSERT_TRUE(logical.has_value());
    for (const std::string path : {"", " ", "\n", "123", "true", "null"})
    {
        SCOPED_TRACE(path);
        const auto statement = binder->parseAndBindSingle(
            fmt::format(
                R"(
            CREATE PHYSICAL SOURCE FOR input TYPE File SET (
                '{}' AS "SOURCE".FILE_PATH,
                'worker-1:8080' AS "SOURCE".HOST,
                2 AS "SOURCE".MAX_INFLIGHT_BUFFERS,
                'CSV' AS INPUT_FORMATTER."TYPE",
                '1' AS INPUT_FORMATTER.FIELD_DELIMITER,
                '{}' AS INPUT_FORMATTER.TUPLE_DELIMITER))",
                path,
                "\n"));
        ASSERT_TRUE(statement.has_value()) << statement.error().what();
        const auto result = sourceStatementHandler->apply(std::get<CreatePhysicalSourceStatement>(*statement));
        ASSERT_TRUE(result.has_value()) << result.error().what();
        const auto& [source] = *result;
        EXPECT_EQ(source.getPluginData().getAs<FileSourceConfig>().filePath.string(), path);
        EXPECT_EQ(source.getMaxInflightBuffers(), 2);
        EXPECT_EQ(source.getHost(), Host{"worker-1:8080"});
    }
}

TEST_F(StatementBinderTest, BindQuotedIdentifiers)
{
    const std::string createLogicalSourceStatement
        = ""
          "CREATE LOGICAL SOURCE \"testSource\" (\"attribute1\" UINT32 NOT NULL, \"attribute2\" VARSIZED NOT NULL)"
          "";
    const auto statement1 = binder->parseAndBindSingle(createLogicalSourceStatement);
    ASSERT_TRUE(statement1.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateLogicalSourceStatement>(*statement1));
    const auto createdSourceResult = sourceStatementHandler->apply(std::get<CreateLogicalSourceStatement>(*statement1));
    ASSERT_TRUE(createdSourceResult.has_value());
    const auto [actualSource] = createdSourceResult.value();
    auto expectedSchema = Schema<UnqualifiedUnboundField, Ordered>{
        UnqualifiedUnboundField{Identifier::parse("\"attribute1\""), DataType::Type::UINT32},
        UnqualifiedUnboundField{Identifier::parse("\"attribute2\""), DataType::Type::VARSIZED}};
    ASSERT_EQ(actualSource.getLogicalSourceName(), Identifier::parse("\"testSource\""));
    ASSERT_EQ(*actualSource.getSchema(), expectedSchema);
}

TEST_F(StatementBinderTest, BindCreateBindSource)
{
    const std::string createLogicalSourceStatement
        = "CREATE LOGICAL SOURCE testSource (attribute1 UINT32 NOT NULL, attribute2 VARSIZED NOT NULL)";
    const auto statement1 = binder->parseAndBindSingle(createLogicalSourceStatement);
    ASSERT_TRUE(statement1.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateLogicalSourceStatement>(*statement1));
    const auto createdSourceResult = sourceStatementHandler->apply(std::get<CreateLogicalSourceStatement>(*statement1));
    ASSERT_TRUE(createdSourceResult.has_value());
    const auto [actualSource] = createdSourceResult.value();
    auto expectedSchema = Schema<UnqualifiedUnboundField, Ordered>{
        UnqualifiedUnboundField{Identifier::parse("ATTRIBUTE1"), DataType::Type::UINT32},
        UnqualifiedUnboundField{Identifier::parse("ATTRIBUTE2"), DataType::Type::VARSIZED}};
    ASSERT_EQ(actualSource.getLogicalSourceName(), Identifier::parse("TESTSOURCE"));
    ASSERT_EQ(*actualSource.getSchema(), expectedSchema);

    const std::string createPhysicalSourceStatement
        = R"(CREATE PHYSICAL SOURCE FOR testSource TYPE File SET (0 as "SOURCE".MAX_INFLIGHT_BUFFERS, '/dev/null' AS "SOURCE".FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE", '\n' AS INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS INPUT_FORMATTER.FIELD_DELIMITER))";
    const auto statement2 = binder->parseAndBindSingle(createPhysicalSourceStatement);

    ASSERT_TRUE(statement2.has_value());
    ASSERT_TRUE(std::holds_alternative<CreatePhysicalSourceStatement>(*statement2));
    const auto physicalSourceResult = sourceStatementHandler->apply(std::get<CreatePhysicalSourceStatement>(*statement2));
    ASSERT_TRUE(physicalSourceResult.has_value());
    const auto [physicalSource] = physicalSourceResult.value();
    ASSERT_EQ(physicalSource.getLogicalSourceName(), actualSource.getLogicalSourceName());
    ASSERT_EQ(physicalSource.getInputFormatterDescriptor().getInputFormatterType(), Identifier::parse("CSV"));
    ASSERT_EQ(physicalSource.getSourceType(), Identifier::parse("FILE"));
    ASSERT_EQ(physicalSource.getPluginData().getAs<const FileSourceConfig&>().filePath, "/dev/null");
    ASSERT_EQ(physicalSource.getPhysicalSourceId().getRawValue(), 1);

    const std::string dropPhysicalSourceStatement = "DROP PHYSICAL SOURCE WHERE ID = 1";
    const auto statement3 = binder->parseAndBindSingle(dropPhysicalSourceStatement);
    ASSERT_TRUE(statement3.has_value());
    ASSERT_TRUE(std::holds_alternative<DropPhysicalSourceStatement>(*statement3));
    const auto droppedResult = sourceStatementHandler->apply(std::get<DropPhysicalSourceStatement>(*statement3));
    ASSERT_TRUE(droppedResult.has_value());
    const auto [dropped] = droppedResult.value();
    ASSERT_EQ(dropped.getPhysicalSourceId().getRawValue(), 1);
    auto remainingPhysicalSources = sourceCatalog->getPhysicalSources(actualSource);
    ASSERT_TRUE(remainingPhysicalSources.has_value());
    ASSERT_EQ(remainingPhysicalSources.value().size(), 0);

    const std::string dropLogicalSourceStatement = "DROP LOGICAL SOURCE WHERE NAME = 'TESTSOURCE'";
    const auto statement4 = binder->parseAndBindSingle(dropLogicalSourceStatement);
    ASSERT_TRUE(statement4.has_value());
    ASSERT_TRUE(std::holds_alternative<DropLogicalSourceStatement>(*statement4));
    const auto dropped2Result = sourceStatementHandler->apply(std::get<DropLogicalSourceStatement>(*statement4));
    ASSERT_TRUE(dropped2Result.has_value());
    const auto [sourceName, schema] = dropped2Result.value();
    ASSERT_EQ(sourceName, Identifier::parse("TESTSOURCE"));
    auto remainingLogicalSources = sourceCatalog->getLogicalToPhysicalSourceMapping();
    ASSERT_EQ(remainingLogicalSources.size(), 0);
}

TEST_F(StatementBinderTest, BindCreateBindSourceWithInvalidConfigs)
{
    auto schema = Schema<UnqualifiedUnboundField, Ordered>{
        UnqualifiedUnboundField{Identifier::parse("ATTRIBUTE1"), DataType::Type::UINT32},
        UnqualifiedUnboundField{Identifier::parse("ATTRIBUTE2"), DataType::Type::VARSIZED}};
    const auto logicalSourceOpt = sourceCatalog->addLogicalSource(Identifier::parse("TESTSOURCE"), schema);
    ASSERT_TRUE(logicalSourceOpt.has_value());
}

TEST_F(StatementBinderTest, BindCreateSink)
{
    const std::string createSinkStatement = "CREATE SINK testSink (attribute1 UINT32, attribute2 VARSIZED) TYPE File SET ('/dev/null' AS "
                                            "\"SINK\".FILE_PATH, 'CSV' AS \"SINK\".OUTPUT_FORMAT)";
    const auto statement = binder->parseAndBindSingle(createSinkStatement);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateSinkStatement>(*statement));
    const auto createdSinkResult = sinkStatementHandler->apply(std::get<CreateSinkStatement>(*statement));
    ASSERT_TRUE(createdSinkResult.has_value());
    const auto [actualSink] = createdSinkResult.value();
    auto expectedSchema = Schema<QualifiedUnboundField, Ordered>{
        QualifiedUnboundField{
            Identifier::parse("ATTRIBUTE1"), DataTypeProvider::provideDataType(DataType::Type::UINT32, DataType::NULLABLE::IS_NULLABLE)},
        QualifiedUnboundField{
            Identifier::parse("ATTRIBUTE2"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE)}};
    ASSERT_EQ(actualSink.getSinkName(), Identifier::parse("TESTSINK"));
    const auto correctSchemaType
        = std::holds_alternative<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(actualSink.getSchema());
    ASSERT_TRUE(correctSchemaType);
    const auto actualSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(actualSink.getSchema());
    ASSERT_EQ(*actualSchema, expectedSchema);
    ASSERT_EQ(actualSink.getSinkType(), "FILE");
    ASSERT_EQ(actualSink.getPluginSinkConfiguration().getPluginData().getAs<const FileSinkConfig&>().filePath, "/dev/null");
    ASSERT_EQ(actualSink.getOutputFormatterDescriptor().getOutputFormatterType(), Identifier::parse("CSV"));

    const std::string dropSinkStatement = "DROP SINK WHERE NAME = 'TESTSINK'";
    const auto statement2 = binder->parseAndBindSingle(dropSinkStatement);
    ASSERT_TRUE(statement2.has_value());
    ASSERT_TRUE(std::holds_alternative<DropSinkStatement>(*statement2));
    const auto droppedResult = sinkStatementHandler->apply(std::get<DropSinkStatement>(*statement2));
    ASSERT_TRUE(droppedResult.has_value());
    const auto [dropped] = droppedResult.value();
    ASSERT_EQ(dropped.getSinkName(), Identifier::parse("TESTSINK"));
    auto remainingSinks = sinkCatalog->getAllSinkDescriptors();
    ASSERT_EQ(remainingSinks.size(), 0);
}

/// TODO #764 Remove test when we have proper schema inference and don't require matching source names in sinks anymore
TEST_F(StatementBinderTest, BindCreateSinkWithQualifiedColumns)
{
    const std::string createSinkStatement = "CREATE SINK testSink (attribute1 UINT32, attribute2 VARSIZED NOT NULL) TYPE File "
                                            "SET ('/dev/null' AS \"SINK\".FILE_PATH, 'CSV' AS \"SINK\".OUTPUT_FORMAT)";
    const auto statement = binder->parseAndBindSingle(createSinkStatement);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateSinkStatement>(*statement));
    const auto createdSinkResult = sinkStatementHandler->apply(std::get<CreateSinkStatement>(*statement));
    ASSERT_TRUE(createdSinkResult.has_value());
    const auto [actualSink] = createdSinkResult.value();
    auto expectedSchema = Schema<QualifiedUnboundField, Ordered>{
        QualifiedUnboundField{
            Identifier::parse("ATTRIBUTE1"), DataTypeProvider::provideDataType(DataType::Type::UINT32, DataType::NULLABLE::IS_NULLABLE)},
        QualifiedUnboundField{Identifier::parse("ATTRIBUTE2"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED)}};
    ASSERT_EQ(actualSink.getSinkName(), Identifier::parse("TESTSINK"));
    const auto actualSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(actualSink.getSchema());
    ASSERT_EQ(*actualSchema, expectedSchema);
    ASSERT_EQ(actualSink.getSinkType(), "FILE");
    ASSERT_EQ(actualSink.getPluginSinkConfiguration().getPluginData().getAs<const FileSinkConfig&>().filePath, "/dev/null");
    ASSERT_EQ(actualSink.getOutputFormatterDescriptor().getOutputFormatterType(), Identifier::parse("CSV"));
}

TEST_F(StatementBinderTest, BindDropQuery)
{
    const std::string testUUID = "550e8400-e29b-41d4-a716-446655440000";
    const auto queryString = fmt::format("DROP QUERY WHERE ID = '{}'", testUUID);
    const auto statement = binder->parseAndBindSingle(queryString);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<DropQueryStatement>(*statement));
    ASSERT_EQ(std::get<DropQueryStatement>(*statement).id.getRawValue(), testUUID);

    const std::string queryString2 = "DROP QUERY 1";
    const auto statement2 = binder->parseAndBindSingle(queryString2);
    ASSERT_FALSE(statement2.has_value());
    ASSERT_EQ(statement2.error().code(), ErrorCode::InvalidQuerySyntax);
}

TEST_F(StatementBinderTest, ShowLogicalSources)
{
    const std::vector<std::string_view> createLogicalSources{
        "CREATE LOGICAL SOURCE testSource1 (attribute1 UINT32, attribute2 VARSIZED)",
        "CREATE LOGICAL SOURCE testSource2 (attribute1 UINT32, attribute2 INT32)"};

    for (const auto& createLogicalSource : createLogicalSources)
    {
        const auto statement = binder->parseAndBindSingle(createLogicalSource);
        ASSERT_TRUE(statement.has_value());
        ASSERT_TRUE(sourceStatementHandler->apply(std::get<CreateLogicalSourceStatement>(statement.value())).has_value());
    }

    const std::string allLogicalQueryString = "SHOW LOGICAL SOURCES FORMAT JSON";
    const std::string filteredQuotedLogicalQueryString = "SHOW LOGICAL SOURCES WHERE NAME = 'TESTSOURCE1'";
    const std::string invalidFormatQueryString = "SHOW LOGICAL SOURCES WHERE NAME = 'testSource1' FORMAT INVALID_FORMAT";
    const std::string formatInInvalidPositionString = "SHOW LOGICAL SOURCES FORMAT JSON WHERE NAME = 'testSource' ";

    const auto allSourcesStatementExp = binder->parseAndBindSingle(allLogicalQueryString);
    ASSERT_TRUE(allSourcesStatementExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowLogicalSourcesStatement>(*allSourcesStatementExp));
    const auto [name, format] = std::get<ShowLogicalSourcesStatement>(*allSourcesStatementExp);
    ASSERT_FALSE(name.has_value());
    ASSERT_TRUE(format == StatementOutputFormat::JSON);
    const auto allSourcesStatementResult = sourceStatementHandler->apply(std::get<ShowLogicalSourcesStatement>(*allSourcesStatementExp));
    ASSERT_TRUE(allSourcesStatementResult.has_value());
    ASSERT_EQ(allSourcesStatementResult.value().sources.size(), 2);

    const auto filteredQuotedStatementExp = binder->parseAndBindSingle(filteredQuotedLogicalQueryString);
    ASSERT_TRUE(filteredQuotedStatementExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowLogicalSourcesStatement>(*filteredQuotedStatementExp));
    const auto [name2, format2] = std::get<ShowLogicalSourcesStatement>(*filteredQuotedStatementExp);
    ASSERT_TRUE(name2.has_value());
    ASSERT_EQ(*name2, Identifier::parse("TESTSOURCE1"));
    ASSERT_TRUE(format2 == std::nullopt);
    const auto filteredQuotedSourcesStatementResult
        = sourceStatementHandler->apply(std::get<ShowLogicalSourcesStatement>(*filteredQuotedStatementExp));
    ASSERT_TRUE(filteredQuotedSourcesStatementResult.has_value());
    ASSERT_EQ(filteredQuotedSourcesStatementResult.value().sources.size(), 1);
    ASSERT_EQ(filteredQuotedSourcesStatementResult.value().sources.at(0).getLogicalSourceName(), Identifier::parse("TESTSOURCE1"));

    const auto invalidFormatStatementExp = binder->parseAndBindSingle(invalidFormatQueryString);
    ASSERT_FALSE(invalidFormatStatementExp.has_value());

    const auto formatInInvalidPositionStatementExp = binder->parseAndBindSingle(formatInInvalidPositionString);
    ASSERT_FALSE(formatInInvalidPositionStatementExp.has_value());
}

TEST_F(StatementBinderTest, ShowPhysicalSources)
{
    std::vector<std::string_view> createSourcesStatements;
    createSourcesStatements.emplace_back("CREATE LOGICAL SOURCE testSource1 (attribute1 UINT32, attribute2 VARSIZED)");
    createSourcesStatements.emplace_back("CREATE LOGICAL SOURCE testSource2 (attribute1 UINT32, attribute2 INT32)");
    createSourcesStatements.emplace_back(
        "CREATE PHYSICAL SOURCE FOR testSource1 TYPE File SET (200 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, '/dev/null' AS \"SOURCE\".FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS INPUT_FORMATTER.FIELD_DELIMITER)");
    createSourcesStatements.emplace_back(
        "CREATE PHYSICAL SOURCE FOR testSource2 TYPE File SET (0 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, '/dev/random' AS \"SOURCE\".FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS INPUT_FORMATTER.FIELD_DELIMITER)");
    createSourcesStatements.emplace_back(
        "CREATE PHYSICAL SOURCE FOR testSource2 TYPE File SET (0 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, '/dev/ones' AS \"SOURCE\".FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS INPUT_FORMATTER.FIELD_DELIMITER)");

    for (const auto& sourceStatementString : createSourcesStatements)
    {
        const auto boundStatement = binder->parseAndBindSingle(sourceStatementString);
        ASSERT_TRUE(boundStatement.has_value());
        std::visit(
            [this](auto& statement)
            {
                if constexpr (requires { sourceStatementHandler->apply(statement); })
                {
                    const auto result = sourceStatementHandler->apply(statement);
                    ASSERT_TRUE(result.has_value()) << result.error().what();
                    return;
                }
                INVARIANT(false, "Invalid statement type");
            },
            boundStatement.value());
    }

    const std::string_view allPhysicalSourcesStatementString = "SHOW PHYSICAL SOURCES";
    const std::string_view filteredPhysicalSourcesStatementString = "SHOW PHYSICAL SOURCES WHERE ID = 2 FORMAT JSON";
    const std::string_view physicalSourceForLogicalSourceStatementString = "SHOW PHYSICAL SOURCES FOR testSourCe1 FORMAT TEXT";
    const std::string_view physicalSourceForLogicalSourceStatementFilteredString = "SHOW PHYSICAL SOURCES FOR testSource2 WHERE ID = 3";

    const auto allPhysicalSourcesStatementExp = binder->parseAndBindSingle(allPhysicalSourcesStatementString);
    ASSERT_TRUE(allPhysicalSourcesStatementExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowPhysicalSourcesStatement>(*allPhysicalSourcesStatementExp));
    auto showAllPhysicalSources = std::get<ShowPhysicalSourcesStatement>(*allPhysicalSourcesStatementExp);
    const auto [logicalSource, id, format] = showAllPhysicalSources;
    ASSERT_FALSE(logicalSource.has_value());
    ASSERT_FALSE(id.has_value());
    ASSERT_TRUE(format == std::nullopt);
    const auto allPhysicalSourcesStatementResult = sourceStatementHandler->apply(showAllPhysicalSources);
    ASSERT_TRUE(allPhysicalSourcesStatementResult.has_value());
    ASSERT_EQ(allPhysicalSourcesStatementResult.value().sources.size(), 3);

    const auto filteredPhysicalSourcesStatementExp = binder->parseAndBindSingle(filteredPhysicalSourcesStatementString);
    ASSERT_TRUE(filteredPhysicalSourcesStatementExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowPhysicalSourcesStatement>(*filteredPhysicalSourcesStatementExp));
    auto showFilteredPhysicalSources = std::get<ShowPhysicalSourcesStatement>(*filteredPhysicalSourcesStatementExp);
    const auto [logicalSource2, id2, format2] = showFilteredPhysicalSources;
    ASSERT_FALSE(logicalSource2.has_value());
    ASSERT_TRUE(id2.has_value());
    ASSERT_TRUE(*id2 == 2);
    ASSERT_TRUE(format2 == StatementOutputFormat::JSON);
    const auto filteredPhysicalSourcesStatementResult = sourceStatementHandler->apply(showFilteredPhysicalSources);
    ASSERT_TRUE(filteredPhysicalSourcesStatementResult.has_value());
    ASSERT_EQ(filteredPhysicalSourcesStatementResult.value().sources.size(), 1);
    ASSERT_EQ(
        filteredPhysicalSourcesStatementResult.value().sources.at(0).getPluginData().getAs<const FileSourceConfig&>().filePath,
        "/dev/random");

    const auto physicalSourceForLogicalSourceStatementExp = binder->parseAndBindSingle(physicalSourceForLogicalSourceStatementString);
    ASSERT_TRUE(physicalSourceForLogicalSourceStatementExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowPhysicalSourcesStatement>(*physicalSourceForLogicalSourceStatementExp));
    auto showPhysicalSourceForLogicalSource = std::get<ShowPhysicalSourcesStatement>(*physicalSourceForLogicalSourceStatementExp);
    const auto [logicalSource3, id3, format3] = showPhysicalSourceForLogicalSource;
    ASSERT_TRUE(logicalSource3.has_value());
    ASSERT_EQ(logicalSource3, Identifier::parse("TESTSOURCE1"));
    ASSERT_FALSE(id3.has_value());
    ASSERT_TRUE(format3 == StatementOutputFormat::TEXT);
    const auto physicalSourceForLogicalSourceStatementResult = sourceStatementHandler->apply(showPhysicalSourceForLogicalSource);
    ASSERT_TRUE(physicalSourceForLogicalSourceStatementResult.has_value());
    ASSERT_EQ(physicalSourceForLogicalSourceStatementResult.value().sources.size(), 1);
    ASSERT_EQ(physicalSourceForLogicalSourceStatementResult.value().sources.at(0).getMaxInflightBuffers(), 200);

    const auto physicalSourceForLogicalSourceStatementFilteredExp
        = binder->parseAndBindSingle(physicalSourceForLogicalSourceStatementFilteredString);
    ASSERT_TRUE(physicalSourceForLogicalSourceStatementFilteredExp.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowPhysicalSourcesStatement>(*physicalSourceForLogicalSourceStatementFilteredExp));
    auto showPhysicalSourceForLogicalSourceFiltered
        = std::get<ShowPhysicalSourcesStatement>(*physicalSourceForLogicalSourceStatementFilteredExp);
    const auto [logicalSource4, id4, format4] = showPhysicalSourceForLogicalSourceFiltered;
    ASSERT_TRUE(logicalSource4.has_value());
    ASSERT_EQ(logicalSource4, Identifier::parse("TESTSOURCE2"));
    ASSERT_TRUE(id4.has_value());
    ASSERT_TRUE(*id4 == 3);
    ASSERT_TRUE(format4 == std::nullopt);
    const auto physicalSourceForLogicalSourceStatementFilteredResult
        = sourceStatementHandler->apply(showPhysicalSourceForLogicalSourceFiltered);
    ASSERT_TRUE(physicalSourceForLogicalSourceStatementFilteredResult.has_value());
    ASSERT_EQ(physicalSourceForLogicalSourceStatementFilteredResult.value().sources.size(), 1);
    ASSERT_EQ(
        physicalSourceForLogicalSourceStatementFilteredResult.value()
            .sources.at(0)
            .getPluginData()
            .getAs<const FileSourceConfig&>()
            .filePath.string(),
        "/dev/ones");
}

TEST_F(StatementBinderTest, ShowSinks)
{
    const std::vector<std::string_view> sinkStatements{
        "CREATE SINK testSink1 (attribute1 UINT32, attribute2 VARSIZED) TYPE File SET ('/dev/null' AS \"SINK\".FILE_PATH, 'CSV' AS "
        "\"SINK\".OUTPUT_FORMAT)",
        "CREATE SINK testSink2 (attribute1 UINT32, attribute2 INT32) TYPE File SET ('/dev/null' AS \"SINK\".FILE_PATH, 'CSV' AS "
        "\"SINK\".OUTPUT_FORMAT)"};

    for (const auto& sinkStatement : sinkStatements)
    {
        const auto statement = binder->parseAndBindSingle(sinkStatement);
        ASSERT_TRUE(statement.has_value());
        ASSERT_TRUE(sinkStatementHandler->apply(std::get<CreateSinkStatement>(statement.value())).has_value());
    }

    const std::string allSinksQueryString = "SHOW SINKS FORMAT JSON";
    const std::string filteredQuotedSinksQueryString = "SHOW SINKS WHERE NAME = 'TESTSINK1'";
    const std::string invalidFormatQueryString = "SHOW SINKS WHERE NAME = 'testSink1' FORMAT INVALID_FORMAT";

    const auto allSinksStatementExp = binder->parseAndBindSingle(allSinksQueryString);
    const auto filteredQuotedSinksStatementExp = binder->parseAndBindSingle(filteredQuotedSinksQueryString);
    const auto invalidFormatStatementExp = binder->parseAndBindSingle(invalidFormatQueryString);
    ASSERT_TRUE(allSinksStatementExp.has_value());
    ASSERT_TRUE(filteredQuotedSinksStatementExp.has_value());
    ASSERT_FALSE(invalidFormatStatementExp.has_value());

    auto allSinksStatement = std::get<ShowSinksStatement>(*allSinksStatementExp);
    const auto [name, format] = allSinksStatement;
    ASSERT_FALSE(name.has_value());
    ASSERT_TRUE(format == StatementOutputFormat::JSON);
    auto filteredQuotedSinksStatement = std::get<ShowSinksStatement>(*filteredQuotedSinksStatementExp);
    const auto [name2, format2] = filteredQuotedSinksStatement;
    ASSERT_TRUE(name2.has_value());
    ASSERT_EQ(*name2, Identifier::parse("TESTSINK1"));
    ASSERT_TRUE(format2 == std::nullopt);

    const auto allSinksResult = sinkStatementHandler->apply(allSinksStatement);
    const auto filteredQuotedSinksResult = sinkStatementHandler->apply(filteredQuotedSinksStatement);
    ASSERT_TRUE(allSinksResult.has_value());
    ASSERT_TRUE(filteredQuotedSinksResult.has_value());
    ASSERT_EQ(allSinksResult.value().sinks.size(), 2);
    ASSERT_EQ(filteredQuotedSinksResult.value().sinks.size(), 1);
    ASSERT_EQ(filteredQuotedSinksResult.value().sinks.at(0).getSinkName(), Identifier::parse("TESTSINK1"));
}

#if NES_HAVE_INFERENCE_TESTS
TEST_F(StatementBinderTest, BindCreateModel)
{
    const std::string modelPath = std::string(INFERENCE_TEST_DATA) + "/tiny_identity.onnx";
    /// tiny_identity.onnx has a 100-element f32 tensor on each side; VARSIZED mirrors it as a single bulk-byte field.
    const std::string createModelStatement = "CREATE MODEL identity ('" + modelPath
        + "') "
          "INPUT (f1 VARSIZED) "
          "OUTPUT (o1 VARSIZED)";
    const auto statement = binder->parseAndBindSingle(createModelStatement);
    ASSERT_TRUE(statement.has_value());
    ASSERT_TRUE(std::holds_alternative<CreateModelStatement>(*statement));

    const auto& createModel = std::get<CreateModelStatement>(*statement);
    ASSERT_EQ(createModel.name, "IDENTITY");
    ASSERT_EQ(createModel.path, modelPath);
    ASSERT_EQ(createModel.inputs.size(), 1);
    ASSERT_EQ(createModel.outputs.size(), 1);

    /// CREATE MODEL eagerly loads the model and returns full metadata
    const auto createdResult = modelStatementHandler->apply(createModel);
    ASSERT_TRUE(createdResult.has_value());
    ASSERT_EQ(createdResult.value().name, "IDENTITY");
    ASSERT_EQ(createdResult.value().path, modelPath);
    ASSERT_GT(createdResult.value().inputSchema.size(), 0);
    ASSERT_GT(createdResult.value().outputSchema.size(), 0);

    /// Verify SHOW MODELS returns the registered model with metadata
    const auto showStatement = binder->parseAndBindSingle("SHOW MODELS");
    ASSERT_TRUE(showStatement.has_value());
    ASSERT_TRUE(std::holds_alternative<ShowModelsStatement>(*showStatement));
    const auto showResult = modelStatementHandler->apply(std::get<ShowModelsStatement>(*showStatement));
    ASSERT_TRUE(showResult.has_value());
    ASSERT_EQ(showResult.value().models.size(), 1);
    ASSERT_EQ(showResult.value().models.at(0).name, "IDENTITY");
    ASSERT_EQ(showResult.value().models.at(0).path, modelPath);

    /// Verify duplicate model registration fails
    const auto duplicateResult = modelStatementHandler->apply(createModel);
    ASSERT_FALSE(duplicateResult.has_value());

    /// Verify DROP MODEL removes the model
    const auto dropStatement = binder->parseAndBindSingle("DROP MODEL WHERE NAME = 'IDENTITY'");
    ASSERT_TRUE(dropStatement.has_value());
    ASSERT_TRUE(std::holds_alternative<DropModelStatement>(*dropStatement));
    const auto dropResult = modelStatementHandler->apply(std::get<DropModelStatement>(*dropStatement));
    ASSERT_TRUE(dropResult.has_value());
    ASSERT_EQ(dropResult.value().name, "IDENTITY");

    /// Verify SHOW MODELS is now empty
    const auto showAfterDrop = modelStatementHandler->apply(std::get<ShowModelsStatement>(*showStatement));
    ASSERT_TRUE(showAfterDrop.has_value());
    ASSERT_EQ(showAfterDrop.value().models.size(), 0);

    /// Verify registering with an invalid path fails
    const auto badStatement
        = binder->parseAndBindSingle("CREATE MODEL badModel ('/nonexistent/path.onnx') INPUT (f1 FLOAT32) OUTPUT (o1 FLOAT32)");
    ASSERT_TRUE(badStatement.has_value());
    const auto badResult = modelStatementHandler->apply(std::get<CreateModelStatement>(*badStatement));
    ASSERT_FALSE(badResult.has_value());
}
#endif

TEST_F(StatementBinderTest, BindCreateFunctionOptions)
{
    if (!isUdfBridgeShipped(InProcessBridge))
    {
        GTEST_SKIP() << "UDF bridge " << InProcessBridge << " is not part of this build";
    }
    const std::string function = "CREATE FUNCTION to_euro (amount FLOAT64) RETURNS FLOAT64 EXECUTION INLINE ENTRYPOINT 'currency.to_euro'";
    const auto withoutOptions = binder->parseAndBindSingle(function);
    ASSERT_TRUE(withoutOptions.has_value()) << withoutOptions.error().what();
    EXPECT_EQ(std::get<CreateFunctionStatement>(*withoutOptions).modulePaths, UdfModulePaths{});

    const auto withOptions
        = binder->parseAndBindSingle(function + " SET ('/udfs:/more' AS IMPORT_PATHS, '/lib' AS LIBRARY_PATHS, '/overlay' AS OVERLAY_PATHS)");
    ASSERT_TRUE(withOptions.has_value()) << withOptions.error().what();
    EXPECT_EQ(
        std::get<CreateFunctionStatement>(*withOptions).modulePaths,
        (UdfModulePaths{.imports = {"/udfs", "/more"}, .libraries = {"/lib"}, .overlays = {"/overlay"}}));

    for (const auto* options : {"'/udfs' AS PATHS", "3 AS IMPORT_PATHS", "'' AS IMPORT_PATHS"})
    {
        EXPECT_FALSE(binder->parseAndBindSingle(fmt::format("{} SET ({})", function, options)).has_value()) << options;
    }
}

/// CALLING_CONVENTION takes 'ROW' (the default) or 'PANDAS' in any case; the catalog checks which UDFs may use 'PANDAS'.
TEST_F(StatementBinderTest, BindCreateFunctionCallingConvention)
{
    const std::string function = "CREATE FUNCTION upper (s VARSIZED) RETURNS VARSIZED EXECUTION IN_PROCESS ENTRYPOINT 'udfs.upper'";
    const auto calling = [&](const std::string& options)
    { return std::get<CreateFunctionStatement>(binder->parseAndBindSingle(function + options).value()).callingConvention; };
    EXPECT_EQ(calling(""), UdfCallingConvention::Row);
    EXPECT_EQ(calling(" SET ('PANDAS' AS CALLING_CONVENTION)"), UdfCallingConvention::Pandas);
    EXPECT_EQ(calling(" SET ('pandas' AS CALLING_CONVENTION)"), UdfCallingConvention::Pandas);
    EXPECT_EQ(calling(" SET ('ROW' AS CALLING_CONVENTION)"), UdfCallingConvention::Row);
    for (const auto* options : {"'ARROW' AS CALLING_CONVENTION", "1 AS CALLING_CONVENTION"})
    {
        EXPECT_FALSE(binder->parseAndBindSingle(fmt::format("{} SET ({})", function, options)).has_value()) << options;
    }
}

TEST_F(StatementBinderTest, BindCreateModelOptions)
{
    const std::string model = "CREATE MODEL mapper ('mapper.onnx') INPUT (boxes VARSIZED) OUTPUT (location VARSIZED)";
    const auto onCpu = binder->parseAndBindSingle(model + " SET (4 AS THREADS)");
    ASSERT_TRUE(onCpu.has_value()) << onCpu.error().what();
    EXPECT_EQ(std::get<CreateModelStatement>(*onCpu).device, "CPU");
    EXPECT_EQ(std::get<CreateModelStatement>(*onCpu).threads, 4);

    const auto onGpu = binder->parseAndBindSingle(
        model + " SET ('GPU' AS DEVICE, 3 AS THREADS, 'FP16' AS PRECISION, 'boxes:1x1x4,1x22x4,1x128x4' AS SHAPES)");
    ASSERT_TRUE(onGpu.has_value()) << onGpu.error().what();
    EXPECT_EQ(std::get<CreateModelStatement>(*onGpu).device, "GPU");
    EXPECT_EQ(std::get<CreateModelStatement>(*onGpu).threads, 3);
    EXPECT_EQ(std::get<CreateModelStatement>(*onGpu).precision, "FP16");
    EXPECT_EQ(std::get<CreateModelStatement>(*onGpu).shapes, "boxes:1x1x4,1x22x4,1x128x4");

    for (const auto* options :
         {"'TPU' AS DEVICE",
          "'GPU' AS DEVICE",
          "'GPU' AS DEVICE, 3 AS THREADS, 'INT8' AS PRECISION",
          "'GPU' AS DEVICE, 3 AS THREADS, 3 AS SESSIONS",
          "4 AS THREADS, 'FP16' AS PRECISION",
          "'boxes:1x1x4,1x22x4,1x128x4' AS SHAPES"})
    {
        EXPECT_FALSE(binder->parseAndBindSingle(fmt::format("{} SET ({})", model, options)).has_value()) << options;
    }
}

TEST_F(StatementBinderTest, BindCreateModelRejectsBackendClause)
{
    const std::string modelPath = std::string(INFERENCE_TEST_DATA) + "/tiny_identity.onnx";
    /// OpenVINO is the only inference backend, so there is no BACKEND clause to select one.
    const auto withBackendClause = binder->parseAndBindSingle(
        "CREATE MODEL backendClause ('" + modelPath + "' BACKEND openvino) INPUT (f1 VARSIZED) OUTPUT (o1 VARSIZED)");
    ASSERT_FALSE(withBackendClause.has_value());
}

TEST_F(StatementBinderTest, ExplainStatement)
{
    const std::vector<std::string_view> validExplainStatement{
        R"(EXPLAIN SELECT * FROM "source" INTO "sink")", R"(explain SELECT * FROM "source" INTO "sink")"};
    const std::vector<std::string_view> matchingQueries{R"(SELECT * FROM "source" INTO "sink")", R"(SELECT * FROM "source" INTO "sink")"};

    for (const auto& [explain, query] : std::views::zip(validExplainStatement, matchingQueries))
    {
        const auto explainStatementResult = binder->parseAndBindSingle(explain);
        const auto queryStatementResult = binder->parseAndBindSingle(query);
        ASSERT_TRUE(explainStatementResult.has_value());
        ASSERT_TRUE(queryStatementResult.has_value());

        auto explainStatement = std::get<ExplainQueryStatement>(explainStatementResult.value());
        auto queryStatement = std::get<QueryStatement>(queryStatementResult.value());
        EXPECT_EQ(explainStatement.plan, queryStatement.plan);
    }

    const std::vector<std::string_view> badExplainStatement{
        "EXPLAIN CREATE SINK testSink1 (attribute1 UINT32, attribute2 VARSIZED) TYPE File SET ('/dev/null' AS \"SINK\".FILE_PATH, 'CSV' AS "
        "\"SINK\".OUTPUT_FORMAT)",
        "EXPLAIN SHOW PHYSICAL SOURCES"};

    for (const auto& explain : badExplainStatement)
    {
        const auto explainStatementResult = binder->parseAndBindSingle(explain);
        ASSERT_FALSE(explainStatementResult.has_value());
    }
}

TEST_F(StatementBinderTest, ExplainStatementStageOptions)
{
    const auto getExplainStatement = [&](std::string_view sql) -> ExplainQueryStatement
    {
        const auto result = binder->parseAndBindSingle(sql);
        EXPECT_TRUE(result.has_value()) << "Failed to parse: " << sql;
        return std::get<ExplainQueryStatement>(result.value());
    };

    EXPECT_EQ(
        getExplainStatement("EXPLAIN SELECT * FROM testSource INTO testSink").explainStages,
        (std::unordered_set<ExplainStage>{ExplainStage::Logical, ExplainStage::Optimized, ExplainStage::Distributed}));
    EXPECT_EQ(
        getExplainStatement("EXPLAIN (LOGICAL) SELECT * FROM testSource INTO testSink").explainStages,
        std::unordered_set{ExplainStage::Logical});
    EXPECT_EQ(
        getExplainStatement("EXPLAIN (OPTIMIZED) SELECT * FROM testSource INTO testSink").explainStages,
        std::unordered_set{ExplainStage::Optimized});
    EXPECT_EQ(
        getExplainStatement("EXPLAIN (DISTRIBUTED) SELECT * FROM testSource INTO testSink").explainStages,
        std::unordered_set{ExplainStage::Distributed});
    EXPECT_EQ(
        getExplainStatement("EXPLAIN (LOGICAL, OPTIMIZED) SELECT * FROM testSource INTO testSink").explainStages,
        (std::unordered_set{ExplainStage::Logical, ExplainStage::Optimized}));

    EXPECT_FALSE(binder->parseAndBindSingle("EXPLAIN (LOGICAL, LOGICAL) SELECT * FROM testSource INTO testSink").has_value());
}

TEST_F(StatementBinderTest, ExplainStatementFormatOptions)
{
    const auto getExplainStatement = [&](std::string_view sql) -> ExplainQueryStatement
    {
        const auto result = binder->parseAndBindSingle(sql);
        EXPECT_TRUE(result.has_value()) << "Failed to parse: " << sql;
        return std::get<ExplainQueryStatement>(result.value());
    };

    EXPECT_EQ(getExplainStatement("EXPLAIN SELECT * FROM testSource INTO testSink").explainFormat, ExplainFormat::Visual);
    EXPECT_EQ(getExplainStatement("EXPLAIN FORMAT VISUAL SELECT * FROM testSource INTO testSink").explainFormat, ExplainFormat::Visual);
    EXPECT_EQ(getExplainStatement("EXPLAIN FORMAT TEXT SELECT * FROM testSource INTO testSink").explainFormat, ExplainFormat::Text);
    EXPECT_EQ(getExplainStatement("EXPLAIN FORMAT VERBOSE SELECT * FROM testSource INTO testSink").explainFormat, ExplainFormat::Verbose);

    const auto duplicateFormat = binder->parseAndBindSingle("EXPLAIN FORMAT TEXT FORMAT VERBOSE SELECT * FROM testSource INTO testSink");
    EXPECT_FALSE(duplicateFormat.has_value());
}

TEST_F(StatementBinderTest, ExplainStatementCombinedOptions)
{
    const auto result = binder->parseAndBindSingle("EXPLAIN (LOGICAL) FORMAT VERBOSE SELECT * FROM testSource INTO testSink");
    ASSERT_TRUE(result.has_value());
    const auto& stmt = std::get<ExplainQueryStatement>(result.value());
    EXPECT_EQ(stmt.explainStages, std::unordered_set{ExplainStage::Logical});
    EXPECT_EQ(stmt.explainFormat, ExplainFormat::Verbose);
}

TEST_F(StatementBinderTest, ExplainStatementCaseInsensitive)
{
    const auto bind = [&](std::string_view sql) { return binder->parseAndBindSingle(sql); };
    EXPECT_TRUE(bind("EXPLAIN (logical) SELECT * FROM testSource INTO testSink").has_value());
    EXPECT_TRUE(bind("EXPLAIN format text SELECT * FROM testSource INTO testSink").has_value());
    EXPECT_TRUE(bind("EXPLAIN (logical) format verbose SELECT * FROM testSource INTO testSink").has_value());
}

TEST_F(StatementBinderTest, CreateWorkerStatementTest)
{
    const std::string statementString
        = R"(CREATE WORKER 'localhost:8080' SET ('localhost:9090' AS "DATA", 32 AS "MAX_OPERATORS", 'localhost2:9090' AS "DOWNSTREAM", 'localhost1:9090' AS "DOWNSTREAM"))";
    const auto statement = binder->parseAndBindSingle(statementString);
    ASSERT_TRUE(statement.has_value()) << "Statement could not be parsed" << statement.error();
    ASSERT_TRUE(std::holds_alternative<CreateWorkerStatement>(*statement));
    ASSERT_EQ(std::get<CreateWorkerStatement>(*statement).host, "localhost:8080");
    ASSERT_EQ(std::get<CreateWorkerStatement>(*statement).dataAddress, "localhost:9090");
    ASSERT_EQ(std::get<CreateWorkerStatement>(*statement).maxOperators, 32U);
}

TEST_F(StatementBinderTest, CreateLogicalQueryPlanRejectsNonQueryStatements)
{
    EXPECT_THROW(AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString("CREATE WORKER 'localhost:8080';"), Exception);
}

TEST_F(StatementBinderTest, ShowVersionStatementTest)
{
    const auto statement = binder->parseAndBindSingle("SHOW VERSION");
    ASSERT_TRUE(statement.has_value()) << "Statement could not be parsed" << statement.error();
    ASSERT_TRUE(std::holds_alternative<ShowVersionStatement>(*statement));
    ASSERT_FALSE(std::get<ShowVersionStatement>(*statement).format.has_value());

    const auto withFormat = binder->parseAndBindSingle("SHOW VERSION FORMAT JSON");
    ASSERT_TRUE(withFormat.has_value()) << "Statement could not be parsed" << withFormat.error();
    ASSERT_EQ(std::get<ShowVersionStatement>(*withFormat).format, StatementOutputFormat::JSON);

    ASSERT_FALSE(binder->parseAndBindSingle("SHOW VERSION WHERE NAME = 'worker'").has_value());
}

TEST_F(StatementBinderTest, LeftOuterJoinParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) LEFT OUTER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, RightOuterJoinParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) RIGHT OUTER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, FullOuterJoinParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) FULL OUTER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, JoinWithoutKeywordParsesToInnerJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::INNER_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, InnerJoinParsesToInnerJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) INNER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::INNER_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, UdfCallParsesInJoinPredicate)
{
    const std::string query = R"(SELECT * FROM (SELECT * FROM s1) INNER JOIN (SELECT * FROM s2)
ON is_match(leftValue, rightValue) WINDOW TUMBLING(SIZE 1000 MS) INTO sink)";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::INNER_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, JoinPredicateParsesExpressionOperands)
{
    const std::vector<std::string> predicates{
        "s1key + UINT64(1) < s2key",
        "s1key < s2key + 1",
        "ABS(s1key) = s2key",
        "CASTTOTYPE(s1key AS UINT64) = s2key",
        "s1key <> s2key",
    };

    for (const auto& predicate : predicates)
    {
        SCOPED_TRACE(predicate);
        const auto query = fmt::format(
            "SELECT * FROM (SELECT * FROM s1) INNER JOIN (SELECT * FROM s2) "
            "ON {} WINDOW TUMBLING(SIZE 1000 MS) INTO sink",
            predicate);
        const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
        const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
        ASSERT_EQ(1, joins.size());
    }
}

TEST_F(StatementBinderTest, StreamTableAsOfJoinRequiresTimeCharacteristics)
{
    const auto* const timedQuery
        = "SELECT * FROM (SELECT * FROM s1) ASOF JOIN TABLE (SELECT * FROM s2) ON s1key = s2key TIME(s1key, s2key) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(timedQuery);
    const auto joins = getOperatorByType<AsOfJoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_TRUE(joins.front()->isRightTable());

    const auto* const streamQuery = "SELECT * FROM (SELECT * FROM s1) ASOF JOIN (SELECT * FROM s2) TIME(s1key, s2key) INTO sink";
    const auto streamPlan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(streamQuery);
    const auto streamJoins = getOperatorByType<AsOfJoinLogicalOperator>(streamPlan);
    ASSERT_EQ(1, streamJoins.size());
    EXPECT_FALSE(streamJoins.front()->isRightTable());

    const auto* const untimedQuery = "SELECT * FROM (SELECT * FROM s1) ASOF JOIN TABLE (SELECT * FROM s2) ON s1key = s2key INTO sink";
    EXPECT_THROW(AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(untimedQuery), Exception);
}

TEST_F(StatementBinderTest, AsOfJoinRejectsNonEqualityPredicates)
{
    const auto* const query = "SELECT * FROM (SELECT * FROM s1) ASOF JOIN (SELECT * FROM s2) ON s1key < s2key TIME(s1key, s2key) INTO sink";
    EXPECT_THROW(
        {
            try
            {
                static_cast<void>(AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query));
            }
            catch (const Exception& exception)
            {
                EXPECT_EQ(exception.code(), ErrorCode::UnsupportedQuery);
                throw;
            }
        },
        Exception);
}

TEST_F(StatementBinderTest, LowercaseOuterJoinParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) LEFT outer JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LeftJoinWithoutOuterKeywordParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) LEFT JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, RightJoinWithoutOuterKeywordParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) RIGHT JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, FullJoinWithoutOuterKeywordParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) FULL JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseLeftJoinParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) left join (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseRightJoinParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) right join (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseFullJoinParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) full join (SELECT * FROM s2) "
                              "ON s1key = s2key WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = AntlrSQLQueryParser::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, BindQueryWithUnsupportedPredicateNamesEveryKeywordOfThePredicate)
{
    const std::vector<std::pair<std::string, std::string>> predicates{
        {"b IS TRUE", "IS TRUE is not supported"},
        {"b IS NOT TRUE", "IS NOT TRUE is not supported"},
        {"b IS DISTINCT FROM UINT32(5)", "IS DISTINCT FROM is not supported"},
        {"b LIKE VARSIZED('a%')", "LIKE is not supported"},
        {"b NOT LIKE VARSIZED('a%')", "NOT LIKE is not supported"}};

    for (const auto& [predicate, expectedMessage] : predicates)
    {
        SCOPED_TRACE(predicate);
        const auto statement = binder->parseAndBindSingle(fmt::format("SELECT a FROM inputStream WHERE {} INTO outputStream", predicate));
        ASSERT_FALSE(statement.has_value());
        EXPECT_EQ(statement.error().code(), ErrorCode::UnsupportedQuery);
        EXPECT_TRUE(std::string{statement.error().what()}.contains(expectedMessage));
    }
}

TEST_F(StatementBinderTest, BindCreateTCPSink)
{
    const auto statement = binder->parseAndBindSingle(R"(
        CREATE SINK tcpOutput(id UINT64) TYPE TCP SET (
            'worker-1:8080' AS "SINK".HOST,
            'tcp-client' AS "SINK".SOCKET_HOST,
            9000 AS "SINK".SOCKET_PORT,
            'CSV' AS "SINK".OUTPUT_FORMAT,
            4 AS "SINK".MAX_QUEUED_BUFFERS,
            1000 AS "SINK".CONNECT_TIMEOUT_MS,
            2000 AS "SINK".CLOSE_TIMEOUT_MS,
            2 AS "SINK".BACKPRESSURE_LOWER_THRESHOLD,
            4 AS "SINK".BACKPRESSURE_UPPER_THRESHOLD))");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto created = sinkStatementHandler->apply(std::get<CreateSinkStatement>(*statement));
    ASSERT_TRUE(created.has_value()) << created.error().what();
    const auto& [sink] = *created;
    const auto config = sink.getPluginData().getAs<TCPSinkConfig>();
    EXPECT_EQ(config.socketHost, "tcp-client");
    EXPECT_EQ(config.socketPort, 9000U);
    EXPECT_EQ(config.maxQueuedBuffers, 4U);
    EXPECT_EQ(config.connectTimeoutMs, 1000U);
    EXPECT_EQ(config.closeTimeoutMs, 2000U);
    EXPECT_EQ(sink.getBackpressureLowerThreshold(), 2U);
    EXPECT_EQ(sink.getBackpressureUpperThreshold(), 4U);
    EXPECT_EQ(sink.getFormatType(), "CSV");
}

///NOLINTEND(bugprone-unchecked-optional-access)
}
}
