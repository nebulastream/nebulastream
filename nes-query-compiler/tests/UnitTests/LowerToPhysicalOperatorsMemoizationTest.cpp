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

#include <Phases/LowerToPhysicalOperators.hpp>

#include <cstdint>
#include <unordered_map>
#include <utility>
#include <vector>

#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Util.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <PhysicalPlan.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <SourceDescriptorPhysicalOperator.hpp>
#include <UnionPhysicalOperator.hpp>

namespace NES
{
namespace
{

class LowerToPhysicalOperatorsMemoizationTest : public Testing::BaseUnitTest
{
public:
    static void SetUpTestSuite() { Logger::setupLogging("LowerToPhysicalOperatorsMemoizationTest.log", LogLevel::LOG_DEBUG); }

    static Schema<UnqualifiedUnboundField, Ordered> createSchema()
    {
        return Schema<UnqualifiedUnboundField, Ordered>{
            {Identifier::parse("id"), DataTypeProvider::provideDataType(DataType::Type::UINT64)},
            {Identifier::parse("value"), DataTypeProvider::provideDataType(DataType::Type::UINT64)}};
    }

    static LogicalOperator withPhysicalTraits(
        const LogicalOperator& op, const Schema<UnqualifiedUnboundField, Ordered>& schema, std::vector<OriginId> origins = {OriginId{1}})
    {
        auto traits = op.getTraitSet();
        traits.insert(MemoryLayoutTypeTrait{MemoryLayoutType::ROW_LAYOUT});
        traits.insert(FieldOrderingTrait{schema});
        std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier> mapping;
        for (const auto& field : schema)
        {
            mapping.emplace(field, QualifiedIdentifier{field.getFullyQualifiedName()});
        }
        traits.insert(FieldMappingTrait{std::move(mapping)});
        traits.insert(OutputOriginIdsTrait{std::move(origins)});
        return op.withTraitSet(std::move(traits));
    }

    LogicalOperator makeSource(OriginId originId)
    {
        const auto schema = createSchema();
        const auto configSchema = SourceConfigSchema::create(Identifier::parse("File"), Identifier::parse("CSV"));
        EXPECT_TRUE(configSchema.has_value());
        const Schema<LiteralConfigValue, Ordered> values{
            LiteralConfigValue{QualifiedIdentifier::parse("file_path"), "/dev/null"},
            LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
            LiteralConfigValue{QualifiedIdentifier::parse("type"), "CSV"}};
        auto resolved = configSchema->resolveConfigs(values); /// NOLINT(bugprone-unchecked-optional-access)
        EXPECT_TRUE(resolved.has_value());
        auto [general, plugin, formatter, declaredSchema] = std::move(*resolved); /// NOLINT(bugprone-unchecked-optional-access)
        const auto descriptor = PhysicalSourceBuilder{std::move(general), std::move(plugin), std::move(formatter)}
                                    .build(PhysicalSourceId{nextPhysicalSourceId++}, schema)
                                    .value();
        return withPhysicalTraits(SourceDescriptorLogicalOperator::create(descriptor), schema, {originId});
    }

    static LogicalOperator makeSink(const LogicalOperator& child)
    {
        const auto schema = createSchema();
        const auto configSchema = SinkConfigSchema::create(Identifier::parse("Print"), Identifier::parse("CSV"));
        EXPECT_TRUE(configSchema.has_value());
        const Schema<LiteralConfigValue, Ordered> values{
            LiteralConfigValue{QualifiedIdentifier::parse("host"), "localhost"},
            LiteralConfigValue{QualifiedIdentifier::parse("OUTPUT_FORMATTER.TYPE"), "CSV"}};
        auto resolved = configSchema->resolveConfigs(values); /// NOLINT(bugprone-unchecked-optional-access)
        EXPECT_TRUE(resolved.has_value());
        auto [general, anonymousSchema, plugin, formatter] = std::move(*resolved); /// NOLINT(bugprone-unchecked-optional-access)
        const auto descriptor = SinkDescriptor::createAnonymous(
            INITIAL_SINK_ID,
            std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(schema),
            std::move(general),
            std::move(plugin),
            std::move(formatter));
        return withPhysicalTraits(SinkLogicalOperator::create(child, descriptor), schema);
    }

    static LogicalPlan makePlan(LogicalOperator sink) { return LogicalPlan{QueryId{1}, {std::move(sink)}}; }

private:
    int64_t nextPhysicalSourceId = INITIAL_PHYSICAL_SOURCE_ID.getRawValue();
};

TEST_F(LowerToPhysicalOperatorsMemoizationTest, MemoizesSharedLogicalOperatorByPointerIdentity)
{
    const auto schema = createSchema();
    const auto sharedSource = makeSource(OriginId{1});
    const auto innerUnion = withPhysicalTraits(UnionLogicalOperator::create({sharedSource, sharedSource}), schema);
    const auto outerUnion = withPhysicalTraits(UnionLogicalOperator::create({innerUnion, innerUnion}), schema);
    const auto plan = makePlan(makeSink(outerUnion));

    const auto physicalPlan = LowerToPhysicalOperators::apply(plan, defaultConfiguration<QueryExecutionConfiguration>());
    ASSERT_EQ(physicalPlan.getRootOperators().size(), 1U);
    const auto sourceWrapper = physicalPlan.getRootOperators().front();
    EXPECT_TRUE(sourceWrapper->getPhysicalOperator().tryGet<SourceDescriptorPhysicalOperator>().has_value());
    ASSERT_EQ(sourceWrapper->getChildren().size(), 2U);

    const auto innerLeftRename = sourceWrapper->getChildren()[0];
    const auto innerRightRename = sourceWrapper->getChildren()[1];
    ASSERT_EQ(innerLeftRename->getChildren().size(), 1U);
    ASSERT_EQ(innerRightRename->getChildren().size(), 1U);
    const auto innerUnionWrapper = innerLeftRename->getChildren()[0];
    EXPECT_EQ(innerUnionWrapper, innerRightRename->getChildren()[0]);
    EXPECT_TRUE(innerUnionWrapper->getPhysicalOperator().tryGet<UnionPhysicalOperator>().has_value());
    ASSERT_EQ(innerUnionWrapper->getChildren().size(), 2U);
}

TEST_F(LowerToPhysicalOperatorsMemoizationTest, DoesNotConflateDistinctInstancesSharingOperatorId)
{
    const auto schema = createSchema();
    const auto sourceA = makeSource(OriginId{1});
    const auto sourceB = makeSource(OriginId{2});
    const LogicalOperator sourceBWithSameId{
        detail::OperatorModel<SourceDescriptorLogicalOperator>{*sourceB.getAs<SourceDescriptorLogicalOperator>(), sourceA.getId()}};

    ASSERT_EQ(sourceA.getId(), sourceBWithSameId.getId());
    ASSERT_NE(sourceA, sourceBWithSameId);

    const auto combined
        = withPhysicalTraits(UnionLogicalOperator::create({sourceA, sourceBWithSameId}), schema, {OriginId{1}, OriginId{2}});
    const auto plan = makePlan(makeSink(combined));

    const auto physicalPlan = LowerToPhysicalOperators::apply(plan, defaultConfiguration<QueryExecutionConfiguration>());
    ASSERT_EQ(physicalPlan.getRootOperators().size(), 2U);
    EXPECT_NE(physicalPlan.getRootOperators()[0], physicalPlan.getRootOperators()[1]);
}

}
}
