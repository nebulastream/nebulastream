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

#include <string>

#include <Identifiers/Identifiers.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Sources/FileSourceConfig.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <fmt/format.h>
#include <gtest/gtest.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <BaseUnitTest.hpp>
#include <BridgeConfig.hpp>
#include <CatalogConfig.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <PlanningTestUtil.hpp>
#include <TCPSink.hpp>

namespace NES
{
class DescriptorConfigTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("DescriptorConfigTest.log", LogLevel::LOG_DEBUG); }

    void SetUp() override { BaseUnitTest::SetUp(); }
};

///NOLINTBEGIN(bugprone-unchecked-optional-access)
TEST_F(DescriptorConfigTest, AnonymousMQTTSourceAcceptsEmptyMessageDelimiter)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'worker-1:8080' SET ('worker-1:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE SINK output (id UINT64 NOT NULL) TYPE VOID SET ('worker-1:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
        )",
        R"(
        SELECT * FROM MQTT(
            'worker-1:08080' AS "SOURCE".HOST,
            'mqtt-source-test' AS MQTT_SOURCE.TOPIC,
            'mqtt-broker' AS MQTT_SOURCE.SERVER_URI,
            100 AS MQTT_SOURCE.FLUSH_INTERVAL_MS,
            '' AS MQTT_SOURCE.IMPLICIT_MESSAGE_DELIMITER,
            'CSV' AS INPUT_FORMATTER."TYPE",
            SCHEMA(id UINT64 NOT NULL) AS "SOURCE"."SCHEMA") INTO output)");
    auto plan = prepared.optimize();

    const auto sources = getOperatorByType<SourceDescriptorLogicalOperator>(plan[Host{"worker-1:8080"}].front());
    ASSERT_EQ(sources.size(), 1);
    EXPECT_EQ(sources.front().get().getSourceDescriptor().getSourceType(), Identifier::parse("MQTT"));
    EXPECT_EQ(sources.front().get().getSourceDescriptor().getHost(), Host{"worker-1:8080"});
}

TEST_F(DescriptorConfigTest, PhysicalSourcePreservesStringConfigLiterals)
{
    for (const std::string path : {"", " ", "\n", "123", "true", "null"})
    {
        SCOPED_TRACE(path);
        const auto prepared = loadAndBind(
            fmt::format(
                R"(
                CREATE WORKER 'worker-1:8080' SET ('worker-1:9090' AS DATA, 10 AS "MAX_OPERATORS");
                CREATE LOGICAL SOURCE input (id UINT64 NOT NULL);
                CREATE PHYSICAL SOURCE FOR input TYPE File SET (
                    '{}' AS FILE_SOURCE.FILE_PATH,
                    'worker-1:8080' AS "SOURCE".HOST,
                    2 AS "SOURCE".MAX_INFLIGHT_BUFFERS,
                    'CSV' AS INPUT_FORMATTER."TYPE",
                    '1' AS CSV_INPUT_FORMATTER.FIELD_DELIMITER,
                    '{}' AS CSV_INPUT_FORMATTER.TUPLE_DELIMITER);
                CREATE SINK output (id UINT64 NOT NULL) TYPE VOID SET ('worker-1:8080' AS "SINK"."HOST", 'NATIVE' AS OUTPUT_FORMATTER."TYPE");
                )",
                path,
                "\n"),
            "SELECT * FROM input INTO output");
        auto plan = prepared.optimize();

        const auto sources = getOperatorByType<SourceDescriptorLogicalOperator>(plan[Host{"worker-1:8080"}].front());
        ASSERT_EQ(sources.size(), 1);
        const auto& source = sources.front().get().getSourceDescriptor();
        EXPECT_EQ(source.getPluginData().getAs<FileSourceConfig>().filePath.string(), path);
        EXPECT_EQ(source.getMaxInflightBuffers(), 2);
        EXPECT_EQ(source.getHost(), Host{"worker-1:8080"});
    }
}

TEST_F(DescriptorConfigTest, BindCreateTCPSink)
{
    const auto prepared = loadAndBind(
        R"(
        CREATE WORKER 'worker-1:8080' SET ('worker-1:9090' AS DATA, 10 AS "MAX_OPERATORS");
        CREATE LOGICAL SOURCE input (id UINT64 NOT NULL);
        CREATE PHYSICAL SOURCE FOR input TYPE File SET (
            'does_not_exist' AS FILE_SOURCE.FILE_PATH,
            'worker-1:8080' AS "SOURCE".HOST,
            'CSV' AS INPUT_FORMATTER."TYPE");
        CREATE SINK tcpOutput (id UINT64 NOT NULL) TYPE TCP SET (
            'worker-1:8080' AS "SINK".HOST,
            'tcp-client' AS TCP_SINK.SOCKET_HOST,
            9000 AS TCP_SINK.SOCKET_PORT,
            'CSV' AS OUTPUT_FORMATTER."TYPE",
            4 AS TCP_SINK.MAX_QUEUED_BUFFERS,
            1000 AS TCP_SINK.CONNECT_TIMEOUT_MS,
            2000 AS TCP_SINK.CLOSE_TIMEOUT_MS,
            2 AS TCP_SINK.BACKPRESSURE_LOWER_THRESHOLD,
            4 AS TCP_SINK.BACKPRESSURE_UPPER_THRESHOLD);
        )",
        "SELECT * FROM input INTO tcpOutput");
    auto plan = prepared.optimize();

    const auto sinks = getOperatorByType<SinkLogicalOperator>(plan[Host{"worker-1:8080"}].front());
    ASSERT_EQ(sinks.size(), 1);
    const auto sink = sinks.front().get().getSinkDescriptor();
    const auto [socketHost, socketPort, connectTimeoutMs, closeTimeoutMs, maxQueuedBuffers] = sink->getPluginData().getAs<TCPSinkConfig>();
    EXPECT_EQ(socketHost, "tcp-client");
    EXPECT_EQ(socketPort, 9000U);
    EXPECT_EQ(maxQueuedBuffers, 4U);
    EXPECT_EQ(connectTimeoutMs, 1000U);
    EXPECT_EQ(closeTimeoutMs, 2000U);
    EXPECT_EQ(sink->getBackpressureLowerThreshold(), 2U);
    EXPECT_EQ(sink->getBackpressureUpperThreshold(), 4U);
    EXPECT_EQ(sink->getFormatType(), "CSV");
}

TEST_F(DescriptorConfigTest, CliSetupStoresResolvedConnectorConfigs)
{
    const auto source = Bridge::resolve_setup_source("File", "worker-1:8080", R"({"file_path":"/dev/null"})", R"({"type":"CSV"})");
    const auto sourceOptions = CatalogConfig::fromJson<CatalogConfig::ResolvedSourceOptions>(std::string{source.source_config});
    const auto formatter = CatalogConfig::fromJson<InputFormatterDescriptor>(std::string{source.parser_config});
    EXPECT_EQ(sourceOptions.pluginConfig.getPluginData().getAs<FileSourceConfig>().filePath.string(), "/dev/null");
    EXPECT_EQ(formatter.getInputFormatterType(), Identifier::parse("CSV"));

    const auto sink = Bridge::resolve_setup_sink("Void", "worker-1:8080", "{}", R"({"type":"NATIVE"})");
    const auto sinkOptions = CatalogConfig::fromJson<CatalogConfig::ResolvedSinkOptions>(std::string{sink});
    EXPECT_EQ(sinkOptions.pluginConfig.getType(), Identifier::parse("VOID"));
    EXPECT_TRUE(sinkOptions.outputFormatter.isNative());
    EXPECT_EQ(sinkOptions.backpressureUpperThreshold, 1000);
    EXPECT_EQ(sinkOptions.backpressureLowerThreshold, 200);
}

TEST_F(DescriptorConfigTest, CliSetupRejectsLegacyFormatterAndUnknownPluginOptions)
{
    EXPECT_THROW(Bridge::resolve_setup_sink("Void", "worker-1:8080", R"({"output_format":"NATIVE"})", "{}"), Exception);
    EXPECT_THROW(Bridge::resolve_setup_source("File", "worker-1:8080", R"({"file_pat":"/dev/null"})", R"({"type":"CSV"})"), Exception);
}

///NOLINTEND(bugprone-unchecked-optional-access)
}
