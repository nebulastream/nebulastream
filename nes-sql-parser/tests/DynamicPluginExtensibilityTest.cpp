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
#include <filesystem>
#include <memory>
#include <string>
#include <variant>
#include <vector>

#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/NautilusPhysicalTypeTrait.hpp>
#include <DataTypes/ScalarTypes.hpp>
#include <DataTypes/UnboundField.hpp>
#include <DataTypes/VarVal.hpp>
#include <Functions/ConstantLoweringTypeTrait.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/FunctionProvider.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <JSONOutputFormatter.hpp>
#include <JSONValueDeserializerTypeTraits.hpp>
#include <JSONValueSerializerTypeTraits.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceNameLogicalOperator.hpp>
#include <Operators/Windows/WindowedAggregationLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatter.hpp>
#include <OutputFormatters/ValueSerializerTypeTraits.hpp>
#include <Plans/BinderTargetTraits.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Plans/LogicalPlanBuilder.hpp>
#include <Plugins/PluginLoader.hpp>
#include <SQLQueryParser/StatementBinder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Types/NESType.hpp>
#include <Types/NESTypeCatalog.hpp>
#include <Util.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <BaseUnitTest.hpp>
#include <DataTypeRegistry.hpp>
#include <InputFormatIndexer.hpp>
#include <LogicalFunctionRegistry.hpp>
#include <ModelCatalog.hpp>
#include <PhysicalFunctionRegistry.hpp>
#include <ValueDeserializerTypeTraits.hpp>
#include <WindowTypeRegistry.hpp>

namespace NES
{
namespace
{

class DynamicPluginExtensibilityTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite()
    {
        Logger::setupLogging("DynamicPluginExtensibilityTest.log", LogLevel::LOG_DEBUG);
    }
};

TEST_F(DynamicPluginExtensibilityTest, LoadDynamicPluginAndUseEndToEndWithoutCoreHardcoding)
{
    const std::filesystem::path pluginPath{DYNAMIC_EXTENSIBILITY_PLUGIN_PATH};
    ASSERT_TRUE(std::filesystem::exists(pluginPath)) << "Dynamic plugin .so missing at " << pluginPath;

    auto& catalog = NESTypeCatalog::instance();

    /// Before loading the dynamic `.so` plugin, none of its types/functions/windows/registries exist.
    EXPECT_FALSE(catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("METERS")).has_value());
    EXPECT_FALSE(catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("TRIPLE")).has_value());
    EXPECT_FALSE(catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("PLUGIN_COUNT")).has_value());
    EXPECT_FALSE(catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("PLUGIN_SOURCE")).has_value());
    EXPECT_FALSE(catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("PLUGIN_SINK")).has_value());
    EXPECT_FALSE(UnaryWindowTypeRegistry::instance().contains("MICRO_TUMBLING"));
    EXPECT_FALSE(PhysicalFunctionRegistry::instance().contains("Triple"));

    /// Load the dynamic `.so` plugin at runtime via `dlopen` + `nes_describe_plugin`.
    ASSERT_NO_THROW(PluginLoader::loadDynamicPlugin(pluginPath));
    /// Loading the same canonical `.so` path twice is safely idempotent.
    ASSERT_NO_THROW(PluginLoader::loadDynamicPlugin(pluginPath));

    /// 1. Custom scalar `NESTypeConstructor` (`METERS`) and derived `OPTIONAL(METERS)` external traits.
    const auto metersCtorOpt = catalog.findSqlTypeConstructor(QualifiedIdentifier::parse("METERS"));
    ASSERT_TRUE(metersCtorOpt.has_value());
    const auto metersTypeExp = metersCtorOpt->getUnderlyingTypeConstructor().instantiate();
    ASSERT_TRUE(metersTypeExp.has_value());
    const NESType metersType = *metersTypeExp;
    const NESType optionalMetersType = OptionalType::make(metersType);
    EXPECT_EQ(fmt::format("{}", metersType), "METERS");
    EXPECT_EQ(fmt::format("{}", optionalMetersType), "OPTIONAL(METERS)");
    EXPECT_EQ(fmt::format("{}", OptionalType::make(Int32Type::makeNESType())), "OPTIONAL(INT32)");

    /// Built-in type classes recognize `METERS` automatically.
    EXPECT_TRUE(DataTypeRegistry::scalarDataTypeClass().validate(metersType));
    EXPECT_TRUE(DataTypeRegistry::numericDataTypeClass().validate(metersType));
    EXPECT_TRUE(DataTypeRegistry::integerDataTypeClass().validate(metersType));

    /// External traits attached by the `.so` plugin resolve on `METERS` AND derive automatically onto `OPTIONAL(METERS)`.
    ASSERT_TRUE(metersType.hasTypeTrait<NautilusPhysicalTypeTrait>());
    ASSERT_TRUE(optionalMetersType.hasTypeTrait<NautilusPhysicalTypeTrait>());
    EXPECT_FALSE(metersType.tryGetTypeTrait<NautilusPhysicalTypeTrait>()->isNullable);
    EXPECT_TRUE(optionalMetersType.tryGetTypeTrait<NautilusPhysicalTypeTrait>()->isNullable);

    ASSERT_TRUE(metersType.hasTypeTrait<ConstantLoweringTypeTrait>());
    ASSERT_TRUE(optionalMetersType.hasTypeTrait<ConstantLoweringTypeTrait>());

    ASSERT_TRUE(metersType.hasTypeTrait<DefaultValueDeserializerTypeTrait>());
    EXPECT_EQ(metersType.tryGetTypeTrait<DefaultValueDeserializerTypeTrait>()->deserializerKey, "DefaultINT64");
    ASSERT_TRUE(optionalMetersType.hasTypeTrait<DefaultValueDeserializerTypeTrait>());
    EXPECT_EQ(optionalMetersType.tryGetTypeTrait<DefaultValueDeserializerTypeTrait>()->deserializerKey, "DefaultINT64");

    ASSERT_TRUE(metersType.hasTypeTrait<DefaultValueSerializerTypeTrait>());
    EXPECT_EQ(metersType.tryGetTypeTrait<DefaultValueSerializerTypeTrait>()->serializerKey, "DefaultINT64");
    ASSERT_TRUE(metersType.hasTypeTrait<JSONValueSerializerTypeTrait>());
    EXPECT_EQ(metersType.tryGetTypeTrait<JSONValueSerializerTypeTrait>()->serializerKey, "JSONMETERS");
    ASSERT_TRUE(optionalMetersType.hasTypeTrait<JSONValueSerializerTypeTrait>());
    EXPECT_EQ(optionalMetersType.tryGetTypeTrait<JSONValueSerializerTypeTrait>()->serializerKey, "JSONMETERS");

    /// JSONOutputFormatter resolves the plugin's format-specific `JSONValueSerializerTypeTrait` without knowing `METERS`.
    const JSONOutputFormatter jsonFormatter(
        {QualifiedIdentifier::parse("DIST")}, JSONOutputFormatterConfig{.valueSerializers = ""});
    EXPECT_EQ(jsonFormatter.getSerializerType(QualifiedIdentifier::parse("DIST"), metersType), "JSONMETERS");
    EXPECT_EQ(jsonFormatter.getSerializerType(QualifiedIdentifier::parse("DIST"), optionalMetersType), "JSONMETERS");

    /// Nautilus `VarVal` and min/max helpers dispatch to `METERS`'s external `NautilusPhysicalTypeTrait`.
    const VarVal minMeters = createNautilusMinValue(metersType);
    const VarVal maxMeters = createNautilusMaxValue(metersType);
    EXPECT_FALSE(minMeters.isNullable());
    EXPECT_FALSE(maxMeters.isNullable());
    const VarVal castedMeters = VarVal{int32_t{42}}.castToType(metersType);
    EXPECT_FALSE(castedMeters.isNullable());

    /// Constant lowering works for `METERS` and `OPTIONAL(METERS)` (non-null AND NULL) through `ConstantLoweringTypeTrait`.
    const FieldMappingTrait emptyFieldMapping{{}};
    const auto metersValExp = metersType.construct(NESValueParameters::positional({Int64Type::createValue(123)}));
    ASSERT_TRUE(metersValExp.has_value());
    const auto metersConstFn = ConstantValueLogicalFunction::tryCreate(*metersValExp);
    ASSERT_TRUE(metersConstFn.has_value());
    EXPECT_NO_THROW((void)QueryCompilation::FunctionProvider::lowerFunction(*metersConstFn, emptyFieldMapping));

    const auto nullMetersConstFn = ConstantValueLogicalFunction::tryCreate(OptionalType::createNullValue(metersType));
    ASSERT_TRUE(nullMetersConstFn.has_value());
    EXPECT_NO_THROW((void)QueryCompilation::FunctionProvider::lowerFunction(*nullMetersConstFn, emptyFieldMapping));

    /// 2. Lowering the plugin's `TRIPLE` scalar function via `FunctionProvider` into its `PhysicalFunction`.
    const auto tripleLogicalFnOpt = LogicalFunctionRegistry::instance().find("TRIPLE");
    ASSERT_TRUE(tripleLogicalFnOpt.has_value());
    const LogicalOperator dummySourceOp = LogicalPlanBuilder::createLogicalPlan(Identifier::parse("dummy_source")).getRootOperators().front();
    const Field idField{dummySourceOp, Identifier::parse("ID"), DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}};
    const auto tripleLogical = (*tripleLogicalFnOpt)(LogicalFunctionRegistryArguments{.children = {FieldAccessLogicalFunction{idField}}});
    const FieldMappingTrait fieldMapping{
        std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier>{{idField.unbound(), QualifiedIdentifier::parse("ID")}}};
    EXPECT_NO_THROW((void)QueryCompilation::FunctionProvider::lowerFunction(tripleLogical, fieldMapping));

    /// 3. End-to-end SQL statement binding combining ALL dynamically loaded plugin extensions in ONE query:
    ///    - `PLUGIN_SOURCE('sensor_stream')` via `RelationalStreamTypeTrait`
    ///    - `PLUGIN_SINK('out_sink')` via `SinkTargetTypeTrait`
    ///    - `PLUGIN_COUNT(*)` via `WildcardAggregationTypeTrait`
    ///    - `TRIPLE(id)` via `LogicalFunctionRegistry`
    ///    - `MICRO_TUMBLING(ts, SIZE 10 SEC)` via `UnaryWindowTypeRegistry`
    auto sourceCatalogHandle = SourceCatalog::create();
    auto sourceCatalog = copyPtr(sourceCatalogHandle);
    auto sinkCatalog = std::make_shared<SinkCatalog>();
    auto modelCatalog = std::make_shared<ModelCatalog>();
    StatementBinder binder{sourceCatalog, sinkCatalog, modelCatalog};

    const std::string sql = "SELECT PLUGIN_COUNT(*) AS cnt, SUM(TRIPLE(id)) AS tripled_sum "
                            "FROM PLUGIN_SOURCE('sensor_stream') "
                            "WINDOW MICRO_TUMBLING(ts, SIZE 10 SEC) "
                            "INTO PLUGIN_SINK('out_sink')";
    const auto boundStmtExp = binder.parseAndBindSingle(sql);
    ASSERT_TRUE(boundStmtExp.has_value()) << "Failed to bind dynamic-plugin SQL query: " << boundStmtExp.error().what();
    ASSERT_TRUE(std::holds_alternative<QueryStatement>(*boundStmtExp));

    const auto& queryPlan = std::get<QueryStatement>(*boundStmtExp).plan;
    const auto sinkOps = getOperatorByType<SinkLogicalOperator>(queryPlan);
    ASSERT_EQ(sinkOps.size(), 1);
    EXPECT_EQ(sinkOps[0]->getSinkName(), Identifier::parse("out_sink"));

    const auto sourceOps = getOperatorByType<SourceNameLogicalOperator>(queryPlan);
    ASSERT_EQ(sourceOps.size(), 1);
    EXPECT_EQ(sourceOps[0]->getLogicalSourceName(), Identifier::parse("sensor_stream"));

    const auto windowAggOps = getOperatorByType<WindowedAggregationLogicalOperator>(queryPlan);
    ASSERT_EQ(windowAggOps.size(), 1);
    ASSERT_EQ(windowAggOps[0]->getWindowAggregation().size(), 2);
    EXPECT_EQ(windowAggOps[0]->getWindowAggregation()[0].function->getName(), "PluginCount");
    EXPECT_EQ(windowAggOps[0]->getWindowAggregation()[1].function->getName(), "Sum");

    /// Also verify `METERS` is usable directly as a SQL column type in `CREATE LOGICAL SOURCE`.
    const auto createSrcExp = binder.parseAndBindSingle(
        "CREATE LOGICAL SOURCE distance_stream (dist METERS NOT NULL, default_dist METERS, opt_dist OPTIONAL(METERS))");
    ASSERT_TRUE(createSrcExp.has_value()) << "Failed to bind CREATE LOGICAL SOURCE with METERS: " << createSrcExp.error().what();
    ASSERT_TRUE(std::holds_alternative<CreateLogicalSourceStatement>(*createSrcExp));
    const auto& srcStmt = std::get<CreateLogicalSourceStatement>(*createSrcExp);
    ASSERT_EQ(srcStmt.schema.size(), 3);
    ASSERT_TRUE(srcStmt.schema[0].has_value());
    ASSERT_TRUE(srcStmt.schema[1].has_value());
    ASSERT_TRUE(srcStmt.schema[2].has_value());
    EXPECT_EQ(srcStmt.schema[0]->getDataType(), (DataType{DataType::Type::INT64, DataType::NULLABLE::NOT_NULLABLE}));
    EXPECT_EQ(srcStmt.schema[1]->getDataType(), (DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}));
    EXPECT_EQ(srcStmt.schema[2]->getDataType(), (DataType{DataType::Type::INT64, DataType::NULLABLE::IS_NULLABLE}));
}

}
}
