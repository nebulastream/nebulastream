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
#include <DataTypeRegistry.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/InferModelLogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/AnonymousSinkLogicalOperator.hpp>
#include <Operators/Sources/AnonymousSourceLogicalOperator.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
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
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterConfigRegistry.hpp>
#include <InputFormatterConfigSchemaRegistry.hpp>
#include <MQTTSource.hpp>
#include <ModelCatalog.hpp>
#include <ModelRegistry.hpp>
#include <QueryId.hpp>
#include <TCPSink.hpp>

namespace NES
{
namespace
{

class StatementBinderTest : public Testing::BaseUnitTest
{
public:
    std::shared_ptr<SourceCatalog> sourceCatalog;
    std::shared_ptr<SinkCatalog> sinkCatalog;
    std::shared_ptr<ModelCatalog> modelCatalog;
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
        auto sourceCatalogHandle = SourceCatalog::create();
        sourceCatalog = copyPtr(sourceCatalogHandle);
        sinkCatalog = std::make_shared<SinkCatalog>();
        modelCatalog = std::make_shared<ModelCatalog>();
        binder = std::make_shared<StatementBinder>(sourceCatalog, sinkCatalog, modelCatalog);
        sourceStatementHandler = std::make_shared<SourceStatementHandler>(sourceCatalog);
        sinkStatementHandler = std::make_shared<SinkStatementHandler>(sinkCatalog, DefaultHost{"localhost:9090"});
        modelStatementHandler = std::make_shared<ModelStatementHandler>(modelCatalog);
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
    EXPECT_EQ(predicate, "TEXT = 123 AND FLAG = false AND false = false");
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
                              "INTO FileSink(\n"
                              "'out.csv' AS FILE_SINK.FILE_PATH,\n"
                              "'CSV' as OUTPUT_FORMATTER.\"TYPE\",\n"
                              "SCHEMA(id UINT64, text VARSIZED) AS \"SINK\".\"SCHEMA\")\n";
    const auto statement = binder->parseAndBindSingle(query);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;

    const auto anonymousSinkOperatorList = getOperatorByType<AnonymousSinkLogicalOperator>(plan);
    ASSERT_EQ(1, anonymousSinkOperatorList.size());

    const auto& anonymousSinkOperator = anonymousSinkOperatorList.at(0);

    ASSERT_EQ(Identifier::parse("FILESINK"), anonymousSinkOperator->getSinkType());

    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{
            Identifier::parse("ID"), DataTypeProvider::provideDataType(DataType::Type::UINT64, DataType::NULLABLE::IS_NULLABLE)},
        UnqualifiedUnboundField{
            Identifier::parse("TEXT"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED, DataType::NULLABLE::IS_NULLABLE)}};

    const auto sinkSchema = anonymousSinkOperator->getSinkSchema();
    const auto* boundSchema = std::get_if<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(&sinkSchema);
    ASSERT_NE(nullptr, boundSchema);
    EXPECT_EQ(schema, **boundSchema);

    const auto fileSinkConfig = anonymousSinkOperator->getPluginSinkConfiguration().getPluginData().getAs<FileSinkConfig>();
    EXPECT_EQ(std::filesystem::path{"out.csv"}, fileSinkConfig.filePath);
    EXPECT_EQ(Identifier::parse("CSV"), anonymousSinkOperator->getOutputFormatterDescriptor().getOutputFormatterType());
}

TEST_F(StatementBinderTest, AnonymousSourceQuery)
{
    const std::string query = "SELECT id, text \n"
                              "FROM FileSource(\n"
                              "'input.csv' AS FILE_SOURCE.FILE_PATH,\n"
                              "'localhost:9090' AS \"SOURCE\".HOST,\n"
                              "'CSV' AS INPUT_FORMATTER.\"TYPE\",\n"
                              "SCHEMA(id UINT64, text VARSIZED) AS \"SOURCE\".\"SCHEMA\")\n"
                              "INTO output\n";
    const auto statement = binder->parseAndBindSingle(query);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*statement));

    const auto plan = std::get<QueryStatement>(*statement).plan;

    const auto anonymousSourceOperatorList = getOperatorByType<AnonymousSourceLogicalOperator>(plan);
    ASSERT_EQ(1, anonymousSourceOperatorList.size());

    const auto& anonymousSourceOperator = anonymousSourceOperatorList.at(0);

    ASSERT_EQ(Identifier::parse("FILESOURCE"), anonymousSourceOperator->getPluginSourceConfig().getType());
    ASSERT_EQ(Identifier::parse("CSV"), anonymousSourceOperator->getInputFormatterDescriptor().getInputFormatterType());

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
        SELECT * FROM MQTTSource(
            'worker-1:8080' AS "SOURCE".HOST,
            'mqtt-source-test' AS MQTT_SOURCE.TOPIC,
            'mqtt-broker' AS MQTT_SOURCE.SERVER_URI,
            100 AS MQTT_SOURCE.FLUSH_INTERVAL_MS,
            '' AS MQTT_SOURCE.IMPLICIT_MESSAGE_DELIMITER,
            'CSV' AS INPUT_FORMATTER."TYPE",
            SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA") INTO output)");
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    const auto sources = getOperatorByType<AnonymousSourceLogicalOperator>(std::get<QueryStatement>(*statement).plan);
    ASSERT_EQ(sources.size(), 1);
    const auto& source = sources.front();
    EXPECT_EQ(source->getPluginSourceConfig().getType(), Identifier::parse("MQTTSOURCE"));
    const auto mqttCfg = source->getPluginSourceConfig().getPluginData().getAs<MQTTSourceConfig>();
    EXPECT_EQ(mqttCfg.implicitMessageDelimiter, "");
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
            CREATE PHYSICAL SOURCE FOR input TYPE FileSource SET (
                '{}' AS FILE_SOURCE.FILE_PATH,
                'worker-1:8080' AS "SOURCE".HOST,
                2 AS "SOURCE".MAX_INFLIGHT_BUFFERS,
                'CSV' AS INPUT_FORMATTER."TYPE",
                '1' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER,
                '{}' AS CSV_INPUT_FORMATTER.TUPLE_DELIMITER))",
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
        = R"(CREATE PHYSICAL SOURCE FOR testSource TYPE FileSource SET (0 as "SOURCE".MAX_INFLIGHT_BUFFERS, 'localhost:9090' AS "SOURCE".HOST, '/dev/null' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER."TYPE", '\n' AS CSV_INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER))";
    const auto statement2 = binder->parseAndBindSingle(createPhysicalSourceStatement);

    ASSERT_TRUE(statement2.has_value()) << statement2.error().what();
    ASSERT_TRUE(std::holds_alternative<CreatePhysicalSourceStatement>(*statement2));
    const auto physicalSourceResult = sourceStatementHandler->apply(std::get<CreatePhysicalSourceStatement>(*statement2));
    ASSERT_TRUE(physicalSourceResult.has_value()) << physicalSourceResult.error().what();
    const auto [physicalSource] = physicalSourceResult.value();
    ASSERT_EQ(physicalSource.getLogicalSourceName(), actualSource.getLogicalSourceName());
    ASSERT_EQ(physicalSource.getInputFormatterDescriptor().getInputFormatterType(), Identifier::parse("CSV"));
    ASSERT_EQ(physicalSource.getSourceType(), Identifier::parse("FILESOURCE"));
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
    const std::string createSinkStatement
        = "CREATE SINK testSink (attribute1 UINT32, attribute2 VARSIZED) TYPE FileSink SET ('/dev/null' AS "
          "FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER.\"TYPE\")";
    const auto statement = binder->parseAndBindSingle(createSinkStatement);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<CreateSinkStatement>(*statement));
    const auto createdSinkResult = sinkStatementHandler->apply(std::get<CreateSinkStatement>(*statement));
    ASSERT_TRUE(createdSinkResult.has_value()) << createdSinkResult.error().what();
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
    ASSERT_EQ(actualSink.getSinkType(), "FILESINK");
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
    const std::string createSinkStatement = "CREATE SINK testSink (attribute1 UINT32, attribute2 VARSIZED NOT NULL) TYPE FileSink "
                                            "SET ('/dev/null' AS FILE_SINK.FILE_PATH, 'CSV' AS OUTPUT_FORMATTER.\"TYPE\")";
    const auto statement = binder->parseAndBindSingle(createSinkStatement);
    ASSERT_TRUE(statement.has_value()) << statement.error().what();
    ASSERT_TRUE(std::holds_alternative<CreateSinkStatement>(*statement));
    const auto createdSinkResult = sinkStatementHandler->apply(std::get<CreateSinkStatement>(*statement));
    ASSERT_TRUE(createdSinkResult.has_value()) << createdSinkResult.error().what();
    const auto [actualSink] = createdSinkResult.value();
    auto expectedSchema = Schema<QualifiedUnboundField, Ordered>{
        QualifiedUnboundField{
            Identifier::parse("ATTRIBUTE1"), DataTypeProvider::provideDataType(DataType::Type::UINT32, DataType::NULLABLE::IS_NULLABLE)},
        QualifiedUnboundField{Identifier::parse("ATTRIBUTE2"), DataTypeProvider::provideDataType(DataType::Type::VARSIZED)}};
    ASSERT_EQ(actualSink.getSinkName(), Identifier::parse("TESTSINK"));
    const auto actualSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(actualSink.getSchema());
    ASSERT_EQ(*actualSchema, expectedSchema);
    ASSERT_EQ(actualSink.getSinkType(), "FILESINK");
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
        "CREATE PHYSICAL SOURCE FOR testSource1 TYPE FileSource SET (200 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, 'localhost:9090' AS \"SOURCE\".HOST, '/dev/null' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "CSV_INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER)");
    createSourcesStatements.emplace_back(
        "CREATE PHYSICAL SOURCE FOR testSource2 TYPE FileSource SET (0 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, 'localhost:9090' AS \"SOURCE\".HOST, '/dev/random' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "CSV_INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER)");
    createSourcesStatements.emplace_back(
        "CREATE PHYSICAL SOURCE FOR testSource2 TYPE FileSource SET (0 as "
        "\"SOURCE\".MAX_INFLIGHT_BUFFERS, 'localhost:9090' AS \"SOURCE\".HOST, '/dev/ones' AS FILE_SOURCE.FILE_PATH, 'CSV' AS INPUT_FORMATTER.\"TYPE\", '\n' AS "
        "CSV_INPUT_FORMATTER.TUPLE_DELIMITER, ',' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER)");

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
        "CREATE SINK testSink1 (attribute1 UINT32, attribute2 VARSIZED) TYPE FileSink SET ('/dev/null' AS FILE_SINK.FILE_PATH, 'CSV' AS "
        "OUTPUT_FORMATTER.\"TYPE\")",
        "CREATE SINK testSink2 (attribute1 UINT32, attribute2 INT32) TYPE FileSink SET ('/dev/null' AS FILE_SINK.FILE_PATH, 'CSV' AS "
        "OUTPUT_FORMATTER.\"TYPE\")"};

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
        "EXPLAIN CREATE SINK testSink1 (attribute1 UINT32, attribute2 VARSIZED) TYPE FileSink SET ('/dev/null' AS FILE_SINK.FILE_PATH, 'CSV' AS "
        "OUTPUT_FORMATTER.\"TYPE\")",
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
    EXPECT_THROW((void)StatementBinder::createLogicalQueryPlanFromSQLString("CREATE WORKER 'localhost:8080';"), Exception);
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
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, RightOuterJoinParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) RIGHT OUTER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, FullOuterJoinParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) FULL OUTER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, JoinWithoutKeywordParsesToInnerJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::INNER_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, InnerJoinParsesToInnerJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) INNER JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::INNER_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseOuterJoinParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) LEFT outer JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LeftJoinWithoutOuterKeywordParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) LEFT JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, RightJoinWithoutOuterKeywordParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) RIGHT JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, FullJoinWithoutOuterKeywordParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) FULL JOIN (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_FULL_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseLeftJoinParsesToOuterLeftJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) left join (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_LEFT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseRightJoinParsesToOuterRightJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) right join (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
    const auto joins = getOperatorByType<JoinLogicalOperator>(plan);
    ASSERT_EQ(1, joins.size());
    EXPECT_EQ(JoinLogicalOperator::JoinType::OUTER_RIGHT_JOIN, joins.at(0)->getJoinType());
}

TEST_F(StatementBinderTest, LowercaseFullJoinParsesToOuterFullJoinType)
{
    const std::string query = "SELECT * FROM (SELECT * FROM s1) full join (SELECT * FROM s2) "
                              "ON s1key = s2key BINARY_WINDOW TUMBLING(SIZE 1000 MS) INTO sink";
    const auto plan = StatementBinder::createLogicalQueryPlanFromSQLString(query);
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
        CREATE SINK tcpOutput(id UINT64) TYPE TCPSink SET (
            'worker-1:8080' AS "SINK".HOST,
            'tcp-client' AS TCP_SINK.SOCKET_HOST,
            9000 AS TCP_SINK.SOCKET_PORT,
            'CSV' AS OUTPUT_FORMATTER."TYPE",
            4 AS TCP_SINK.MAX_QUEUED_BUFFERS,
            1000 AS TCP_SINK.CONNECT_TIMEOUT_MS,
            2000 AS TCP_SINK.CLOSE_TIMEOUT_MS,
            2 AS TCP_SINK.BACKPRESSURE_LOWER_THRESHOLD,
            4 AS TCP_SINK.BACKPRESSURE_UPPER_THRESHOLD))");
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

TEST_F(StatementBinderTest, BindInlineOpenVinoModelAndCatalogModelInModelInference)
{
    const std::string mnistPath = std::string(SYSTEST_MODEL_DATA) + "/mnist.onnx";
    const auto inlineQuery = fmt::format(
        R"(
        SELECT *
        FROM MODEL_INFERENCE(
            OPENVINO_MODEL(
                '{}' AS PATH,
                SCHEMA(pixels VARSIZED) AS INPUT,
                SCHEMA(c0 FLOAT32, c1 FLOAT32, c2 FLOAT32, c3 FLOAT32, c4 FLOAT32, c5 FLOAT32, c6 FLOAT32, c7 FLOAT32, c8 FLOAT32, c9 FLOAT32) AS OUTPUT),
            (SELECT FROM_BASE64(pixels) AS pixels FROM input_stream))
        INTO some_sink)",
        mnistPath);

    const auto inlineStmt = binder->parseAndBindSingle(inlineQuery);
#if NES_HAVE_INFERENCE_TESTS
    ASSERT_TRUE(inlineStmt.has_value()) << inlineStmt.error().what();
    const auto& inlinePlan = std::get<QueryStatement>(*inlineStmt).plan;
    const auto inferOps = getOperatorByType<InferModelLogicalOperator>(inlinePlan);
    ASSERT_EQ(inferOps.size(), 1);
    EXPECT_EQ(inferOps.front()->getModel().getSchema().inputs.size(), 1);
    EXPECT_EQ(inferOps.front()->getModel().getSchema().outputs.size(), 10);

    /// Also verify CREATE MODEL + catalog-bound MODEL_INFERENCE(mnist, ...) through parseAndBindEach
    const auto script = fmt::format(
        R"(
        CREATE MODEL mnist ('{}')
        INPUT (pixels VARSIZED)
        OUTPUT (c0 FLOAT32, c1 FLOAT32, c2 FLOAT32, c3 FLOAT32, c4 FLOAT32, c5 FLOAT32, c6 FLOAT32, c7 FLOAT32, c8 FLOAT32, c9 FLOAT32);
        SELECT * FROM MODEL_INFERENCE(mnist, (SELECT FROM_BASE64(pixels) AS pixels FROM input_stream)) INTO some_sink;
        )",
        mnistPath);

    std::optional<LogicalPlan> catalogBoundPlan;
    const auto eachRes = binder->parseAndBindEach(
        script,
        [&](std::expected<Statement, Exception> stmtExp)
        {
            ASSERT_TRUE(stmtExp.has_value()) << stmtExp.error().what();
            if (const auto* createModel = std::get_if<CreateModelStatement>(&*stmtExp))
            {
                ASSERT_TRUE(modelStatementHandler->apply(*createModel).has_value());
            }
            else if (auto* queryStmt = std::get_if<QueryStatement>(&*stmtExp))
            {
                catalogBoundPlan = std::move(queryStmt->plan);
            }
        });
    ASSERT_TRUE(eachRes.has_value()) << eachRes.error().what();
    ASSERT_TRUE(catalogBoundPlan.has_value());
    EXPECT_EQ(getOperatorByType<InferModelLogicalOperator>(*catalogBoundPlan).size(), 1);
#else
    /// Without `ovc` installed in PATH, parsing, type-class resolution, and `OPENVINO_MODEL` binding succeed
    /// and reach `RegisteredModel::create`, which fails with CannotLoadModel (`ovc is not available`).
    ASSERT_FALSE(inlineStmt.has_value());
    EXPECT_EQ(inlineStmt.error().code(), ErrorCode::CannotLoadModel);
#endif
}

TEST_F(StatementBinderTest, BindPolymorphicIreeModelBackendInSqlQuery)
{
    struct SqlIreeModel
    {
        std::string path;
        bool operator==(const SqlIreeModel&) const = default;
    };

    struct SqlIreeModelNESType
    {
        using ValueType = SqlIreeModel;
        bool operator==(const SqlIreeModelNESType&) const = default;
    };

    struct SqlIreeModelTypeTrait
    {
        [[nodiscard]] static ModelSchema getSchema(const NESValue&) { return ModelSchema{}; }

        [[nodiscard]] static std::expected<LogicalOperator, Exception>
        createInferenceOperator(const NESValue&, LogicalOperator child)
        {
            auto proj = ProjectionLogicalOperator::create({}, ProjectionLogicalOperator::Asterisk{true});
            return LogicalOperator{proj.withChildrenUnsafe({std::move(child)})};
        }
    };

    const auto ireeModelType
        = NESType{SqlIreeModelNESType{}}.withTypeTrait(MLModelTypeTrait{SqlIreeModelTypeTrait{}});

    const NESValueParameter<std::string> IREE_PATH{Identifier::parse("PATH"), "Path to IREE model"};

    auto ireeTypeConstructor = makeModelTypeConstructor(
        "IREE_MODEL_SQL_TEST",
        [ireeModelType, &IREE_PATH](const NESValueParameters& params) -> std::expected<NESValue, Exception>
        {
            const auto resolved = createExpectedNESValueArguments(IREE_PATH).resolve(params);
            if (!resolved.has_value())
            {
                return std::unexpected{resolved.error()};
            }
            return NESValue::create(ireeModelType, SqlIreeModel{.path = resolved->get(IREE_PATH)});
        });

    struct TypeConstructorUnregisterGuard
    {
        QualifiedIdentifier registry;
        QualifiedIdentifier name;
        ~TypeConstructorUnregisterGuard() { NESTypeCatalog::instance().unregisterTypeConstructor(registry, name); }
    };

    const auto regName = QualifiedIdentifier::parse("ModelRegistry");
    const auto fnName = QualifiedIdentifier::parse("IREE_MODEL_SQL_TEST");
    ASSERT_TRUE(NESTypeCatalog::instance().registerTypeConstructor(
        regName, NamedNESTypeConstructor{fnName, std::move(ireeTypeConstructor)}, /*exposeToSqlScope=*/true));
    const TypeConstructorUnregisterGuard cleanup{.registry = regName, .name = fnName};

    const std::string sql = R"(
        SELECT *
        FROM MODEL_INFERENCE(
            IREE_MODEL_SQL_TEST('/tmp/iree_model.onnx' AS PATH),
            (SELECT FROM_BASE64(pixels) AS pixels FROM input_stream))
        INTO some_sink)";

    const auto stmtExp = binder->parseAndBindSingle(sql);
    ASSERT_TRUE(stmtExp.has_value()) << stmtExp.error().what();
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*stmtExp));
}

TEST_F(StatementBinderTest, ModelNamesCaseSensitivityDropModelAndNoColumnShadowing)
{
    /// Unregistered model identifier in MODEL_INFERENCE reports UnknownModelName (2040)
    const auto missingModelRes = binder->parseAndBindSingle("SELECT * FROM MODEL_INFERENCE(unknown_model_xyz, input_stream) INTO s");
    ASSERT_FALSE(missingModelRes.has_value());
    EXPECT_EQ(missingModelRes.error().code(), ErrorCode::UnknownModelName);

    /// Quoted model name preserves exact case; DROP MODEL normalizes unquoted names
    const auto quotedCreate = binder->parseAndBindSingle(
        "CREATE MODEL \"myCaseModel\" ('/tmp/m.onnx') INPUT (x FLOAT32) OUTPUT (y FLOAT32)");
    ASSERT_TRUE(quotedCreate.has_value());
    EXPECT_EQ(std::get<CreateModelStatement>(*quotedCreate).name, "myCaseModel");

    const auto unquotedDrop = binder->parseAndBindSingle("DROP MODEL WHERE name = 'mnist'");
    ASSERT_TRUE(unquotedDrop.has_value());
    EXPECT_EQ(std::get<DropModelStatement>(*unquotedDrop).name, "MNIST");

    /// Unqualified 'CSV' AS TYPE on sinks resolves CSV formatter rather than silently falling back to NATIVE,
    /// and duplicate formatter keys fail with InvalidConfigParameter.
    const auto sinkShortType = binder->parseAndBindSingle(
        "CREATE SINK s_csv(x INT32) TYPE FileSink SET ('/tmp/a.csv' AS FILE_PATH, 'localhost:8080' AS HOST, 'CSV' AS TYPE)");
    ASSERT_TRUE(sinkShortType.has_value()) << sinkShortType.error().what();
    EXPECT_FALSE(std::get<CreateSinkStatement>(*sinkShortType).outputFormatterDescriptor.isNative());

    const auto dupSourceFmt = binder->parseAndBindSingle(
        "CREATE PHYSICAL SOURCE FOR src TYPE FileSource SET ('/tmp/a.csv' AS FILE_PATH, 'localhost:8080' AS HOST, "
        "'CSV' AS INPUT_FORMATTER.TYPE, 'JSON' AS INPUT_FORMATTER.TYPE)");
    ASSERT_FALSE(dupSourceFmt.has_value());
    EXPECT_EQ(dupSourceFmt.error().code(), ErrorCode::InvalidConfigParameter);

    /// Multiple sinks in INTO throws NotImplemented; unknown sink with (*) throws UnknownSinkType
    const auto multiSink = binder->parseAndBindSingle("SELECT x FROM src INTO s1, s2");
    ASSERT_FALSE(multiSink.has_value());
    EXPECT_EQ(multiSink.error().code(), ErrorCode::NotImplemented);

    const auto starSink = binder->parseAndBindSingle("SELECT x FROM src INTO NonExistentSink(*)");
    ASSERT_FALSE(starSink.has_value());
    EXPECT_EQ(starSink.error().code(), ErrorCode::UnknownSinkType);

    /// parseAndBindEach propagates exceptions thrown by caller's onStatement callback
    EXPECT_THROW(
        {
            const auto res = binder->parseAndBindEach(
                "SHOW VERSION;", [](std::expected<Statement, Exception>) { throw InvalidConfigParameter("caller callback error"); });
            (void)res;
        },
        Exception);
}

TEST_F(StatementBinderTest, CurriedParameterizedScalarTypeConstructorInSql)
{
    struct TestFixedArrayNESType
    {
        NESType elemType;
        int64_t size = 0;
        bool operator==(const TestFixedArrayNESType&) const = default;

        [[nodiscard]] std::expected<std::vector<NESValue>, Exception> construct(const NESValueParameters& vals) const
        {
            if (vals.size() != static_cast<size_t>(size))
            {
                return std::unexpected{InvalidQuerySyntax("Expected {} elements, got {}", size, vals.size())};
            }
            std::vector<NESValue> elements;
            elements.reserve(vals.size());
            for (size_t i = 0; i < vals.size(); ++i)
            {
                auto elemExp = elemType.construct(NESValueParameters::positional({vals.at(i).value()}));
                if (!elemExp.has_value())
                {
                    return std::unexpected{elemExp.error()};
                }
                elements.push_back(std::move(*elemExp));
            }
            return elements;
        }
    };

    const NESTypeParameter ELEMENT_TYPE{
        Identifier::parse("ELEMENT_TYPE"),
        "Element scalar type",
        DataTypeRegistry::scalarDataTypeClass()};

    const NESNonTypeParameter<int64_t> SIZE{
        Identifier::parse("SIZE"),
        "Array size",
        DataTypeRegistry::integerDataTypeClass(),
        &tryExtractSignedInteger};

    struct TestFixedArrayTypeConstructor
    {
        const NESTypeParameter* elemParam;
        const NESNonTypeParameter<int64_t>* sizeParam;

        bool operator==(const TestFixedArrayTypeConstructor& other) const = default;

        [[nodiscard]] ExpectedNESTypeArguments getExpectedArguments() const
        {
            return createExpectedNESTypeArguments(*elemParam, *sizeParam);
        }

        [[nodiscard]] std::expected<NESType, Exception> instantiate(const InstantiatedNESTypeParameters& bound) const
        {
            return NESType{TestFixedArrayNESType{.elemType = bound.get(*elemParam), .size = bound.get(*sizeParam)}}
                .withTypeTrait(ScalarTypeTrait{})
                .withTypeTrait(LegacyDataTypeTrait::forDataType(DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}));
        }
    };

    struct TypeConstructorUnregisterGuard
    {
        QualifiedIdentifier registry;
        QualifiedIdentifier name;
        ~TypeConstructorUnregisterGuard() { NESTypeCatalog::instance().unregisterTypeConstructor(registry, name); }
    };

    NESTypeConstructor fixedArrayTypeConstructor{TestFixedArrayTypeConstructor{.elemParam = &ELEMENT_TYPE, .sizeParam = &SIZE}};

    const auto regName = QualifiedIdentifier::parse("DataTypeRegistry");
    const auto fnName = QualifiedIdentifier::parse("TEST_FIXED_ARRAY");
    ASSERT_TRUE(NESTypeCatalog::instance().registerTypeConstructor(
        regName, NamedNESTypeConstructor{fnName, std::move(fixedArrayTypeConstructor)}, /*exposeToSqlScope=*/true));
    const TypeConstructorUnregisterGuard cleanup{.registry = regName, .name = fnName};

    /// Curried positional and named type constructor calls in SELECT, plus OPTIONAL(...) and custom parameterized typeDefinitions
    const auto curriedPos = binder->parseAndBindSingle("SELECT TEST_FIXED_ARRAY(INT32, 3)(10, 20, 30) AS arr FROM src INTO s");
    ASSERT_TRUE(curriedPos.has_value()) << curriedPos.error().what();

    const auto curriedNamed = binder->parseAndBindSingle(
        "SELECT TEST_FIXED_ARRAY(OPTIONAL(INT32) AS ELEMENT_TYPE, 2 AS SIZE)(10, 20) AS arr FROM src INTO s");
    ASSERT_TRUE(curriedNamed.has_value()) << curriedNamed.error().what();

    const auto wrongLen = binder->parseAndBindSingle("SELECT TEST_FIXED_ARRAY(INT32, 3)(10, 20) AS arr FROM src INTO s");
    EXPECT_FALSE(wrongLen.has_value());

    const auto paramSchema = binder->parseAndBindSingle(
        "CREATE LOGICAL SOURCE arr_src(a TEST_FIXED_ARRAY(INT32, 4) NOT NULL, b OPTIONAL(INT32), c INT32, d INT32 NOT NULL)");
    ASSERT_TRUE(paramSchema.has_value()) << paramSchema.error().what();
    const auto& boundSchema = std::get<CreateLogicalSourceStatement>(*paramSchema).schema;
    EXPECT_FALSE(boundSchema.getFieldByName(Identifier::parse("A"))->getDataType().nullable);
    EXPECT_TRUE(boundSchema.getFieldByName(Identifier::parse("B"))->getDataType().nullable);
    EXPECT_TRUE(boundSchema.getFieldByName(Identifier::parse("C"))->getDataType().nullable);
    EXPECT_FALSE(boundSchema.getFieldByName(Identifier::parse("D"))->getDataType().nullable);

    /// Contradictory OPTIONAL(INT32) NOT NULL is rejected
    const auto contradictory = binder->parseAndBindSingle("CREATE LOGICAL SOURCE bad_src(x OPTIONAL(INT32) NOT NULL)");
    EXPECT_FALSE(contradictory.has_value());

    /// Curried OPTIONAL(...) value constructors in SQL expressions
    const auto optQuery = binder->parseAndBindSingle(
        "SELECT OPTIONAL(INT32)(42) AS x, OPTIONAL(INT32)(NULL) AS y, CAST(a AS OPTIONAL(INT64)) AS z FROM src INTO s");
    ASSERT_TRUE(optQuery.has_value()) << optQuery.error().what();

    const auto nonNullRejectsNull = binder->parseAndBindSingle("SELECT INT32(NULL) AS x FROM src INTO s");
    EXPECT_FALSE(nonNullRejectsNull.has_value());

    /// Higher-kinded NESTypeConstructorParameter in SQL type definitions and curried expressions
    const NESTypeConstructorParameter WRAPPER_TYPE_CONSTRUCTOR{Identifier::parse("WRAPPER"), "Unary type type constructor to apply"};
    const NESTypeParameter INNER_ELEM{Identifier::parse("INNER_TYPE"), "Inner scalar type", &DataTypeRegistry::scalarDataTypeClass};

    struct TestApplyTypeConstructor
    {
        const NESTypeConstructorParameter* wrapperParam;
        const NESTypeParameter* innerParam;

        bool operator==(const TestApplyTypeConstructor&) const = default;

        [[nodiscard]] ExpectedNESTypeArguments getExpectedArguments() const
        {
            return createExpectedNESTypeArguments(*wrapperParam, *innerParam);
        }

        [[nodiscard]] std::expected<NESType, Exception> instantiate(const InstantiatedNESTypeParameters& bound) const
        {
            return bound.get(*wrapperParam).instantiate(NESTypeParameters::fromTypes({bound.get(*innerParam)}));
        }
    };

    const auto applyName = QualifiedIdentifier::parse("TEST_APPLY_TYPE_CONSTRUCTOR");
    ASSERT_TRUE(NESTypeCatalog::instance().registerTypeConstructor(
        regName,
        NamedNESTypeConstructor{applyName, NESTypeConstructor{TestApplyTypeConstructor{.wrapperParam = &WRAPPER_TYPE_CONSTRUCTOR, .innerParam = &INNER_ELEM}}},
        /*exposeToSqlScope=*/true));
    const TypeConstructorUnregisterGuard cleanupApply{.registry = regName, .name = applyName};

    const auto higherOrderSchema = binder->parseAndBindSingle(
        "CREATE LOGICAL SOURCE ho_src(x TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL, INT32), y TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL AS WRAPPER, INT64 AS INNER_TYPE))");
    ASSERT_TRUE(higherOrderSchema.has_value()) << higherOrderSchema.error().what();
    const auto& hoFields = std::get<CreateLogicalSourceStatement>(*higherOrderSchema).schema;
    EXPECT_TRUE(hoFields.getFieldByName(Identifier::parse("X"))->getDataType().nullable);
    EXPECT_EQ(hoFields.getFieldByName(Identifier::parse("X"))->getDataType().type, DataType::Type::INT32);
    EXPECT_TRUE(hoFields.getFieldByName(Identifier::parse("Y"))->getDataType().nullable);
    EXPECT_EQ(hoFields.getFieldByName(Identifier::parse("Y"))->getDataType().type, DataType::Type::INT64);

    const auto higherOrderCurried = binder->parseAndBindSingle(
        "SELECT TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL, INT32)(NULL) AS a, TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL AS WRAPPER, INT32 AS INNER_TYPE)(42) AS b FROM src INTO s");
    ASSERT_TRUE(higherOrderCurried.has_value()) << higherOrderCurried.error().what();

    /// Passing an already-instantiated type OPTIONAL(INT32) where an unapplied type constructor is expected fails
    EXPECT_FALSE(binder->parseAndBindSingle("CREATE LOGICAL SOURCE bad_ho(x TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL(INT32), INT32))").has_value());
    EXPECT_FALSE(binder->parseAndBindSingle("SELECT TEST_APPLY_TYPE_CONSTRUCTOR(OPTIONAL(INT32), INT32)(42) AS a FROM src INTO s").has_value());
}

///NOLINTEND(bugprone-unchecked-optional-access)
}
}
