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
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/BooleanFunctions/EqualsLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Phases/PipeliningPhase.hpp>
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
#include <MapPhysicalOperator.hpp>
#include <PhysicalPlan.hpp>
#include <QueryExecutionConfiguration.hpp>
#include <SelectionPhysicalOperator.hpp>
#include <SinkPhysicalOperator.hpp>
#include <SourceDescriptorPhysicalOperator.hpp>
#include <UnionPhysicalOperator.hpp>
#include <UnionRenamePhysicalOperator.hpp>

namespace NES
{
/// NOLINTBEGIN(bugprone-unchecked-optional-access)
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

    static LogicalOperator makeSinkWithSchema(const LogicalOperator& child, const Schema<UnqualifiedUnboundField, Ordered>& schema)
    {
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

    static LogicalOperator makeSink(const LogicalOperator& child) { return makeSinkWithSchema(child, createSchema()); }

    static LogicalOperator withCustomPhysicalTraits(
        const LogicalOperator& op,
        const Schema<UnqualifiedUnboundField, Ordered>& orderedSchema,
        std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier> mapping)
    {
        auto traits = op.getTraitSet();
        traits.insert(MemoryLayoutTypeTrait{MemoryLayoutType::ROW_LAYOUT});
        traits.insert(FieldOrderingTrait{orderedSchema});
        traits.insert(FieldMappingTrait{std::move(mapping)});
        traits.insert(OutputOriginIdsTrait{{OriginId{1}}});
        return op.withTraitSet(std::move(traits));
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

TEST_F(LowerToPhysicalOperatorsMemoizationTest, LowersDiamondUnionWithDivergentFieldMappingsAndOrderings)
{
    const auto u64 = DataTypeProvider::provideDataType(DataType::Type::UINT64);
    const UnqualifiedUnboundField idField{Identifier::parse("id"), u64};
    const UnqualifiedUnboundField valField{Identifier::parse("value"), u64};
    const Schema<UnqualifiedUnboundField, Ordered> idThenVal{idField, valField};
    const Schema<UnqualifiedUnboundField, Ordered> valThenId{valField, idField};

    const auto sharedSource = makeSource(OriginId{1});
    const auto srcId = sharedSource.getOutputSchema().getFieldByName(Identifier::parse("id")).value();
    const auto srcVal = sharedSource.getOutputSchema().getFieldByName(Identifier::parse("value")).value();

    /// Branch A: order [id, value], mapping {id -> id.new, value -> value}
    const auto branchA = withCustomPhysicalTraits(
        ProjectionLogicalOperator::create(
            sharedSource,
            {{Identifier::parse("id"), AddLogicalFunction{FieldAccessLogicalFunction{srcId}, ConstantValueLogicalFunction{u64, "1"}}},
             {Identifier::parse("value"), AddLogicalFunction{FieldAccessLogicalFunction{srcVal}, FieldAccessLogicalFunction{srcId}}}},
            ProjectionLogicalOperator::Asterisk{false}),
        idThenVal,
        {{idField, QualifiedIdentifier::create(Identifier::parse("id"), Identifier::parse("new"))},
         {valField, QualifiedIdentifier::create(Identifier::parse("value"))}});

    /// Branch B: reversed order [value, id], mapping {id -> id, value -> value.new}
    const auto branchB = withCustomPhysicalTraits(
        ProjectionLogicalOperator::create(
            sharedSource,
            {{Identifier::parse("value"), AddLogicalFunction{FieldAccessLogicalFunction{srcVal}, ConstantValueLogicalFunction{u64, "2"}}},
             {Identifier::parse("id"), AddLogicalFunction{FieldAccessLogicalFunction{srcId}, FieldAccessLogicalFunction{srcVal}}}},
            ProjectionLogicalOperator::Asterisk{false}),
        valThenId,
        {{idField, QualifiedIdentifier::create(Identifier::parse("id"))},
         {valField, QualifiedIdentifier::create(Identifier::parse("value"), Identifier::parse("new"))}});

    const auto unionOp = withPhysicalTraits(UnionLogicalOperator::create({branchA, branchB}), idThenVal);
    const auto plan = makePlan(makeSinkWithSchema(unionOp, idThenVal));

    const auto physicalPlan = LowerToPhysicalOperators::apply(plan, defaultConfiguration<QueryExecutionConfiguration>());
    ASSERT_EQ(physicalPlan.getRootOperators().size(), 1U);
    const auto srcWrapper = physicalPlan.getRootOperators().at(0);
    ASSERT_EQ(srcWrapper->getChildren().size(), 2U);

    /// Walk each branch (Scan -> Map -> Map -> UnionRename) and verify positional inputFields -> outputFields pairings
    const auto renameAWrapper = srcWrapper->getChildren().at(0)->getChildren().at(0)->getChildren().at(0)->getChildren().at(0);
    const auto renameBWrapper = srcWrapper->getChildren().at(1)->getChildren().at(0)->getChildren().at(0)->getChildren().at(0);
    const auto renameA = renameAWrapper->getPhysicalOperator().get<UnionRenamePhysicalOperator>();
    const auto renameB = renameBWrapper->getPhysicalOperator().get<UnionRenamePhysicalOperator>();

    const std::vector<QualifiedIdentifier> expectedUnionOutputs{
        QualifiedIdentifier::create(Identifier::parse("id")), QualifiedIdentifier::create(Identifier::parse("value"))};
    EXPECT_EQ(renameA.getOutputFields(), expectedUnionOutputs);
    EXPECT_EQ(renameB.getOutputFields(), expectedUnionOutputs);
    EXPECT_EQ(
        renameA.getInputFields(),
        (std::vector<QualifiedIdentifier>{
            QualifiedIdentifier::create(Identifier::parse("id"), Identifier::parse("new")),
            QualifiedIdentifier::create(Identifier::parse("value"))}));
    EXPECT_EQ(
        renameB.getInputFields(),
        (std::vector<QualifiedIdentifier>{
            QualifiedIdentifier::create(Identifier::parse("id")),
            QualifiedIdentifier::create(Identifier::parse("value"), Identifier::parse("new"))}));

    const auto pipelinedPlan = QueryCompilation::PipeliningPhase::apply(physicalPlan);
    ASSERT_EQ(pipelinedPlan->getPipelines().size(), 1U);
    const auto sourcePipeline = pipelinedPlan->getPipelines().at(0);
    ASSERT_EQ(sourcePipeline->getSuccessors().size(), 2U);
    EXPECT_EQ(sourcePipeline->getSuccessors().at(0)->getSuccessors().at(0), sourcePipeline->getSuccessors().at(1)->getSuccessors().at(0));
}

TEST_F(LowerToPhysicalOperatorsMemoizationTest, AsteriskProjectionEmitsMapOnlyForRedirectedChildFields)
{
    const auto u64 = DataTypeProvider::provideDataType(DataType::Type::UINT64);
    const UnqualifiedUnboundField idField{Identifier::parse("id"), u64};
    const UnqualifiedUnboundField valField{Identifier::parse("value"), u64};
    const Schema<UnqualifiedUnboundField, Ordered> idThenVal{idField, valField};

    const auto source = makeSource(OriginId{1});
    const auto srcId = source.getOutputSchema().getFieldByName(Identifier::parse("id")).value();
    const auto redirectMap = std::unordered_map<UnqualifiedUnboundField, QualifiedIdentifier>{
        {idField, QualifiedIdentifier::create(Identifier::parse("id"), Identifier::parse("new"))},
        {valField, QualifiedIdentifier::create(Identifier::parse("value"))}};

    const auto redirectedSelection = withCustomPhysicalTraits(
        SelectionLogicalOperator::create(
            source, EqualsLogicalFunction{FieldAccessLogicalFunction{srcId}, ConstantValueLogicalFunction{u64, "1"}}),
        idThenVal,
        redirectMap);

    /// Asterisk projection resets FieldMappingTrait to canonical names {id -> id, value -> value}: LowerToPhysicalProjection
    /// must emit exactly one MapPhysicalOperator rebinding id.new -> id, and LowerToPhysicalSink then needs no extra Map.
    const auto asteriskOverRedirect = withPhysicalTraits(
        ProjectionLogicalOperator::create(redirectedSelection, {}, ProjectionLogicalOperator::Asterisk{true}), idThenVal);
    const auto planWithRedirect = makePlan(makeSinkWithSchema(asteriskOverRedirect, idThenVal));

    const auto loweredRedirect = LowerToPhysicalOperators::apply(planWithRedirect, defaultConfiguration<QueryExecutionConfiguration>());
    ASSERT_EQ(loweredRedirect.getRootOperators().size(), 1U);
    const auto selectionWrapper = loweredRedirect.getRootOperators().at(0)->getChildren().at(0);
    ASSERT_TRUE(selectionWrapper->getPhysicalOperator().tryGet<SelectionPhysicalOperator>().has_value());

    const auto rebindMapWrapper = selectionWrapper->getChildren().at(0);
    ASSERT_TRUE(rebindMapWrapper->getPhysicalOperator().tryGet<MapPhysicalOperator>().has_value());
    EXPECT_TRUE(rebindMapWrapper->getChildren().at(0)->getPhysicalOperator().tryGet<SinkPhysicalOperator>().has_value());

    /// Conversely, when the child has no .new redirections, an asterisk-only projection emits nothing and is bypassed.
    const auto plainSelection = withPhysicalTraits(
        SelectionLogicalOperator::create(
            source, EqualsLogicalFunction{FieldAccessLogicalFunction{srcId}, ConstantValueLogicalFunction{u64, "1"}}),
        idThenVal);
    const auto plainAsterisk
        = withPhysicalTraits(ProjectionLogicalOperator::create(plainSelection, {}, ProjectionLogicalOperator::Asterisk{true}), idThenVal);
    const auto plainPlan = makePlan(makeSinkWithSchema(plainAsterisk, idThenVal));
    const auto loweredPlain = LowerToPhysicalOperators::apply(plainPlan, defaultConfiguration<QueryExecutionConfiguration>());
    const auto plainSelWrapper = loweredPlain.getRootOperators().at(0)->getChildren().at(0);
    EXPECT_TRUE(plainSelWrapper->getChildren().at(0)->getPhysicalOperator().tryGet<SinkPhysicalOperator>().has_value());
}

TEST_F(LowerToPhysicalOperatorsMemoizationTest, ReorderedSinkLowersAndPipelinesDirectlyWithoutSyntheticProjection)
{
    const auto u64 = DataTypeProvider::provideDataType(DataType::Type::UINT64);
    const UnqualifiedUnboundField idField{Identifier::parse("id"), u64};
    const UnqualifiedUnboundField valField{Identifier::parse("value"), u64};
    const Schema<UnqualifiedUnboundField, Ordered> idThenVal{idField, valField};
    const Schema<UnqualifiedUnboundField, Ordered> valThenId{valField, idField};

    const auto source = makeSource(OriginId{1});
    const auto srcId = source.getOutputSchema().getFieldByName(Identifier::parse("id")).value();
    const auto selection = withPhysicalTraits(
        SelectionLogicalOperator::create(
            source, EqualsLogicalFunction{FieldAccessLogicalFunction{srcId}, ConstantValueLogicalFunction{u64, "1"}}),
        idThenVal);

    const auto reorderedSink = makeSinkWithSchema(selection, valThenId);
    const auto plan = makePlan(reorderedSink);

    const auto physicalPlan = LowerToPhysicalOperators::apply(plan, defaultConfiguration<QueryExecutionConfiguration>());
    ASSERT_EQ(physicalPlan.getRootOperators().size(), 1U);
    const auto selWrapper = physicalPlan.getRootOperators().at(0)->getChildren().at(0);
    ASSERT_TRUE(selWrapper->getPhysicalOperator().tryGet<SelectionPhysicalOperator>().has_value());
    ASSERT_EQ(selWrapper->getChildren().size(), 1U);

    const auto sinkWrapper = selWrapper->getChildren().at(0);
    EXPECT_TRUE(sinkWrapper->getPhysicalOperator().tryGet<SinkPhysicalOperator>().has_value());
    EXPECT_NE(sinkWrapper->getInputSchema(), sinkWrapper->getOutputSchema());

    const auto pipelinedPlan = QueryCompilation::PipeliningPhase::apply(physicalPlan);
    ASSERT_EQ(pipelinedPlan->getPipelines().size(), 1U);
    const auto operatorPipeline = pipelinedPlan->getPipelines().at(0)->getSuccessors().at(0);
    ASSERT_EQ(operatorPipeline->getSuccessors().size(), 1U);
    EXPECT_TRUE(operatorPipeline->getSuccessors().at(0)->isSinkPipeline());
}

}

/// NOLINTEND(bugprone-unchecked-optional-access)
}
