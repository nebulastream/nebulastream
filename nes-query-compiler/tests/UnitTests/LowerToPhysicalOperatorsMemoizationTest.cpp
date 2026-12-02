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
#include <Sinks/SinkCatalog.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/OutputOriginIdsTrait.hpp>
#include <Util/Logger/LogLevel.hpp>
#include <Util/Logger/impl/NesLogger.hpp>
#include <Util/UUID.hpp>
#include <gtest/gtest.h>
#include <BaseUnitTest.hpp>
#include <PhysicalPlan.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <QueryId.hpp>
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
        const auto descriptor = sourceCatalog.getAnonymousSource(
            Identifier::parse("File"),
            schema,
            Host{"localhost"},
            {{Identifier::parse("TYPE"), "CSV"}},
            {{Identifier::parse("file_path"), "/dev/null"}});
        EXPECT_TRUE(descriptor.has_value());
        return withPhysicalTraits(
            SourceDescriptorLogicalOperator::create(descriptor.value()), /// NOLINT(bugprone-unchecked-optional-access)
            schema,
            {originId});
    }

    LogicalOperator makeSink(const LogicalOperator& child) const
    {
        const auto schema = createSchema();
        const auto descriptor = sinkCatalog.getAnonymousSink(
            schema, Identifier::parse("Print"), Host{"localhost"}, {{Identifier::parse("output_format"), "CSV"}}, {});
        EXPECT_TRUE(descriptor.has_value());
        return withPhysicalTraits(
            SinkLogicalOperator::create(child, descriptor.value()), /// NOLINT(bugprone-unchecked-optional-access)
            schema);
    }

    static LogicalPlan makePlan(LogicalOperator sink)
    {
        return LogicalPlan{QueryId::createLocal(LocalQueryId(generateUUID())), {std::move(sink)}};
    }

    SourceCatalog sourceCatalog;
    SinkCatalog sinkCatalog;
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
