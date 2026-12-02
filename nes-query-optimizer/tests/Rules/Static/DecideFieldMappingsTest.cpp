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


#include <algorithm>
#include <functional>
#include <ranges>
#include <string>
#include <utility>
#include <vector>
#include <Rules/Static/DecideFieldMappings.hpp>
#include <Util/OptimizerTestUtils.hpp>


#include <gtest/gtest.h>

#include <DataTypes/DataType.hpp>
#include <DataTypes/DataTypeProvider.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ArithmeticalFunctions/AddLogicalFunction.hpp>
#include <Functions/ArithmeticalFunctions/SubLogicalFunction.hpp>
#include <Functions/CastToTypeLogicalFunction.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/LogicalSource.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldMappingTrait.hpp>

#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/LogicalOperatorFwd.hpp>

namespace NES
{

/// NOLINTBEGIN(bugprone-unchecked-optional-access)
static LogicalSource createLogicalTestSource()
{
    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{Identifier::parse("attribute_a"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_b"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_c"), DataType::Type::VARSIZED}};
    return LogicalSource{Identifier::parse("testSource"), schema};
}

static SourceDescriptor createTestSourceDescriptor(const LogicalSource& logicalSource)
{
    return OptimizerTestUtils{}.createSourceDescriptor(PhysicalSourceId{1}, logicalSource);
}

static SinkDescriptor createTestSinkDescriptor()
{
    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{Identifier::parse("attribute_a"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_b"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_c"), DataType::Type::VARSIZED}};

    return OptimizerTestUtils{}.createSinkDescriptor(Identifier::parse("testSink"), schema);
}

static SinkDescriptor createTestSinkDescriptorWithNewField()
{
    const Schema<UnqualifiedUnboundField, Ordered> schema{
        UnqualifiedUnboundField{Identifier::parse("attribute_a"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_b"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_c"), DataType::Type::VARSIZED},
        UnqualifiedUnboundField{Identifier::parse("new_field"), DataType::Type::INT64}};

    return OptimizerTestUtils{}.createSinkDescriptor(Identifier::parse("testSinkWithNew"), schema);
}

namespace
{

class DecideFieldMappingsTest : public ::testing::Test
{
public:
    explicit DecideFieldMappingsTest()
        : logicalSource(createLogicalTestSource())
        , sourceDescriptor(createTestSourceDescriptor(logicalSource))
        , sinkDescriptor(createTestSinkDescriptor())
    {
    }

protected:
    void SetUp() override { }

    LogicalSource logicalSource;
    SourceDescriptor sourceDescriptor;
    SinkDescriptor sinkDescriptor;
};

TEST_F(DecideFieldMappingsTest, RefreshesMappingsAfterAProjectionSchemaChanges)
{
    const auto source = DecideFieldMappings::withInferredFieldMapping(SourceDescriptorLogicalOperator::create(sourceDescriptor));
    const auto field = source.getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value();
    const auto first = DecideFieldMappings::withInferredFieldMapping(
        ProjectionLogicalOperator::create(
            source, {{Identifier::parse("old_alias"), FieldAccessLogicalFunction{field}}}, ProjectionLogicalOperator::Asterisk{false}));
    const auto changed = DecideFieldMappings::withInferredFieldMapping(
        ProjectionLogicalOperator::create(
            source, {{Identifier::parse("new_alias"), FieldAccessLogicalFunction{field}}}, ProjectionLogicalOperator::Asterisk{false})
            .withTraitSet(first.getTraitSet()));
    const auto newField = changed.getOutputSchema().getFieldByName(Identifier::parse("new_alias")).value();
    EXPECT_TRUE(changed.getTraitSet().get<FieldMappingTrait>()->getMapping(newField.unbound()).has_value());
    EXPECT_EQ(
        changed.getTraitSet().get<FieldMappingTrait>()->getMapping(newField.unbound()).value(), QualifiedIdentifier::parse("new_alias"));
}

TEST_F(DecideFieldMappingsTest, TestNoCollisions)
{
    const auto sourceDescriptorLogicalOperator = SourceDescriptorLogicalOperator::create(sourceDescriptor);
    const std::vector<std::pair<Identifier, LogicalFunction>> projections{
        {Identifier::parse("attribute_a"),
         AddLogicalFunction{
             FieldAccessLogicalFunction{
                 sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()},
             ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::UINT64), "5"}}},
        {
            Identifier::parse("attribute_b"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value()},
        },
        {
            Identifier::parse("attribute_c"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_c")).value()},
        }};
    const auto projectionOperator
        = ProjectionLogicalOperator::create(sourceDescriptorLogicalOperator, projections, ProjectionLogicalOperator::Asterisk{false});
    const auto sinkOperator = SinkLogicalOperator::create(projectionOperator, sinkDescriptor);
    const LogicalPlan logicalPlan{QueryId{1}, {sinkOperator->withInferredSchema()}};

    auto annotated = DecideFieldMappings{}.apply(logicalPlan);

    std::function<void(const LogicalOperator&)> recurAssert = [&recurAssert](const LogicalOperator& logicalOperator)
    {
        for (const auto& child : logicalOperator->getChildren())
        {
            recurAssert(child);
        }
        if (logicalOperator.tryGetAs<SinkLogicalOperator>().has_value())
        {
            return;
        }
        const auto outputSchema = logicalOperator.getOutputSchema();
        const auto fieldA = outputSchema.getFieldByName(Identifier::parse("attribute_a")).value();
        const auto fieldB = outputSchema.getFieldByName(Identifier::parse("attribute_b")).value();
        const auto fieldC = outputSchema.getFieldByName(Identifier::parse("attribute_c")).value();
        const auto traitSet = logicalOperator->getTraitSet();
        const auto fieldMappingTrait = traitSet.tryGet<FieldMappingTrait>().value();


        for (const auto& field : {fieldA, fieldB, fieldC})
        {
            const auto fieldHash = std::hash<Field>{}(field);
            const auto fieldInMap = *std::ranges::find_if(
                fieldMappingTrait->getUnderlying() | std::views::keys,
                [&field](const auto& iter) { return iter.getFullyQualifiedName() == field.getFullyQualifiedName(); });
            const auto fieldHashInMap = std::hash<UnqualifiedUnboundField>{}(fieldInMap);
            const auto mapping = fieldMappingTrait->getMapping(field.unbound());
            EXPECT_TRUE(mapping.has_value());
            EXPECT_EQ(QualifiedIdentifier{field.getLastName()}, mapping.value());
        }
    };

    recurAssert(annotated.getRootOperators().at(0));
}

TEST_F(DecideFieldMappingsTest, TestCollisions)
{
    const auto sourceDescriptorLogicalOperator = SourceDescriptorLogicalOperator::create(sourceDescriptor);

    /// Equivalent to SELECT attribute_a + 5 as attribute_a, attribute_a + attribute_b as attribute_b, attribute_c as attribute_c
    /// We'd expect attribute_a to receive a redirection mapping while attribute_b/c do not since they are only accessed in one projection
    const std::vector<std::pair<Identifier, LogicalFunction>> projections{
        {Identifier::parse("attribute_a"),
         AddLogicalFunction{
             FieldAccessLogicalFunction{
                 sourceDescriptorLogicalOperator.getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()},
             ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::UINT64), "5"}}},
        {Identifier::parse("attribute_b"),
         AddLogicalFunction{
             FieldAccessLogicalFunction{
                 sourceDescriptorLogicalOperator.getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value()},
             FieldAccessLogicalFunction{
                 sourceDescriptorLogicalOperator.getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()},
         }},
        {
            Identifier::parse("attribute_c"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator.getOutputSchema().getFieldByName(Identifier::parse("attribute_c")).value()},
        }};
    auto projectionOperator
        = ProjectionLogicalOperator::create(sourceDescriptorLogicalOperator, projections, ProjectionLogicalOperator::Asterisk{false});
    const auto sinkOperator = SinkLogicalOperator::create(projectionOperator, sinkDescriptor);
    const LogicalPlan logicalPlan{QueryId{1}, {sinkOperator}};
    projectionOperator = logicalPlan.getRootOperators().at(0)->getChildren().at(0).tryGetAs<ProjectionLogicalOperator>().value();

    auto projectionOutputSchema = projectionOperator->getOutputSchema();
    auto fieldB = projectionOutputSchema[Identifier::parse("attribute_b")].value();
    auto projectionAccessedFields = projectionOperator->getAccessedFieldsForOutput();
    for (const auto& [field, accessed] : projectionOperator->getAccessedFieldsForOutput())
    {
        EXPECT_TRUE(std::ranges::find(projectionOutputSchema, field) != std::ranges::end(projectionOutputSchema));
    }

    auto annotated = DecideFieldMappings{}.apply(logicalPlan);

    std::function<void(const LogicalOperator&)> recurAssert = [&recurAssert](const LogicalOperator& logicalOperator)
    {
        for (const auto& child : logicalOperator->getChildren())
        {
            recurAssert(child);
        }
        if (logicalOperator.tryGetAs<SinkLogicalOperator>().has_value()
            || logicalOperator.tryGetAs<SourceDescriptorLogicalOperator>().has_value())
        {
            return;
        }
        const auto outputSchema = logicalOperator.getOutputSchema();
        const auto fieldA = outputSchema.getFieldByName(Identifier::parse("attribute_a")).value();
        const auto fieldB = outputSchema.getFieldByName(Identifier::parse("attribute_b")).value();
        const auto fieldC = outputSchema.getFieldByName(Identifier::parse("attribute_c")).value();
        const auto traitSet = logicalOperator->getTraitSet();
        const auto fieldMappingTrait = traitSet.tryGet<FieldMappingTrait>().value();
        const auto mapping = fieldMappingTrait->getMapping(fieldA.unbound()).value();
        const auto expected = QualifiedIdentifier::create(Identifier::parse("attribute_a"), Identifier::parse("new"));
        EXPECT_EQ(expected, mapping);

        for (const auto& field : {fieldB, fieldC})
        {
            EXPECT_EQ(QualifiedIdentifier{field.getLastName()}, fieldMappingTrait->getMapping(field.unbound()).value());
        }
    };
    recurAssert(annotated.getRootOperators().at(0));
}

TEST_F(DecideFieldMappingsTest, TestProjectionToNewField)
{
    const auto sourceDescriptorLogicalOperator = SourceDescriptorLogicalOperator::create(sourceDescriptor);
    const auto sinkDescriptorWithNew = createTestSinkDescriptorWithNewField();

    /// Equivalent to SELECT attribute_a, attribute_b, attribute_c, attribute_a - attribute_b AS new_field
    /// This mirrors the failing query: SELECT id, value, timestamp, id - value AS new FROM stream INTO streamSinkWithNew
    /// None of the fields should receive a redirection mapping since there are no read-write conflicts:
    /// - attribute_a, attribute_b, attribute_c are simple pass-throughs
    /// - new_field is a new computed field that doesn't overwrite any existing field
    const std::vector<std::pair<Identifier, LogicalFunction>> projections{
        {
            Identifier::parse("attribute_a"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()},
        },
        {
            Identifier::parse("attribute_b"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value()},
        },
        {
            Identifier::parse("attribute_c"),
            FieldAccessLogicalFunction{
                sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_c")).value()},
        },
        {Identifier::parse("new_field"),
         SubLogicalFunction{
             CastToTypeLogicalFunction{
                 DataTypeProvider::provideDataType(DataType::Type::INT64),
                 {FieldAccessLogicalFunction{
                     sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()}}},
             CastToTypeLogicalFunction{
                 DataTypeProvider::provideDataType(DataType::Type::INT64),
                 FieldAccessLogicalFunction{
                     sourceDescriptorLogicalOperator->getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value()}}}},
    };
    const auto projectionOperator
        = ProjectionLogicalOperator::create(sourceDescriptorLogicalOperator, projections, ProjectionLogicalOperator::Asterisk{false});
    const auto sinkOperator = SinkLogicalOperator::create(projectionOperator, sinkDescriptorWithNew);
    const LogicalPlan logicalPlan{QueryId{1}, {sinkOperator->withInferredSchema()}};

    auto annotated = DecideFieldMappings{}.apply(logicalPlan);

    std::function<void(const LogicalOperator&)> recurAssert = [&recurAssert](const LogicalOperator& logicalOperator)
    {
        for (const auto& child : logicalOperator->getChildren())
        {
            recurAssert(child);
        }
        if (logicalOperator.tryGetAs<SinkLogicalOperator>().has_value()
            || logicalOperator.tryGetAs<SourceDescriptorLogicalOperator>().has_value())
        {
            return;
        }
        const auto outputSchema = logicalOperator.getOutputSchema();
        const auto fieldA = outputSchema.getFieldByName(Identifier::parse("attribute_a")).value();
        const auto fieldB = outputSchema.getFieldByName(Identifier::parse("attribute_b")).value();
        const auto fieldC = outputSchema.getFieldByName(Identifier::parse("attribute_c")).value();
        const auto newField = outputSchema.getFieldByName(Identifier::parse("new_field")).value();
        const auto traitSet = logicalOperator->getTraitSet();
        const auto fieldMappingTrait = traitSet.tryGet<FieldMappingTrait>().value();

        /// All fields should have simple mappings (no redirects) since there are no read-write conflicts
        for (const auto& field : {fieldA, fieldB, fieldC, newField})
        {
            const auto mapping = fieldMappingTrait->getMapping(field.unbound());
            EXPECT_TRUE(mapping.has_value());
            EXPECT_EQ(QualifiedIdentifier{field.getLastName()}, mapping.value());
        }
    };
    recurAssert(annotated.getRootOperators().at(0));
}

TEST_F(DecideFieldMappingsTest, RenameProjectionShouldBeReportedAsAccessed)
{
    const Schema<UnqualifiedUnboundField, Ordered> renamedSinkSchema{
        UnqualifiedUnboundField{Identifier::parse("renamed_a"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_b"), DataType::Type::UINT64},
        UnqualifiedUnboundField{Identifier::parse("attribute_c"), DataType::Type::VARSIZED}};
    const auto renamedSink = OptimizerTestUtils{}.createSinkDescriptor(Identifier::parse("renamedSink"), renamedSinkSchema);
    const auto sourceOp = SourceDescriptorLogicalOperator::create(sourceDescriptor);
    const std::vector<std::pair<Identifier, LogicalFunction>> projections{
        {Identifier::parse("renamed_a"),
         FieldAccessLogicalFunction{sourceOp.getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value()}},
        {Identifier::parse("attribute_b"),
         FieldAccessLogicalFunction{sourceOp.getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value()}},
        {Identifier::parse("attribute_c"),
         FieldAccessLogicalFunction{sourceOp.getOutputSchema().getFieldByName(Identifier::parse("attribute_c")).value()}}};
    auto projectionOp = ProjectionLogicalOperator::create(sourceOp, projections, ProjectionLogicalOperator::Asterisk{false});
    const auto sinkOp = SinkLogicalOperator::create(projectionOp, renamedSink);
    const LogicalPlan plan{QueryId{1}, {sinkOp->withInferredSchema()}};
    const auto projectionFromPlan = plan.getRootOperators().at(0)->getChildren().at(0).tryGetAs<ProjectionLogicalOperator>().value();
    EXPECT_TRUE(projectionFromPlan->getAccessedFieldsForOutput().contains(
        projectionFromPlan->getOutputSchema()[Identifier::parse("renamed_a")].value()));
}

TEST_F(DecideFieldMappingsTest, DiamondUnionNormalizesDivergentBranchMappings)
{
    const auto sharedSource = SourceDescriptorLogicalOperator::create(sourceDescriptor);
    const auto srcFieldA = sharedSource.getOutputSchema().getFieldByName(Identifier::parse("attribute_a")).value();
    const auto srcFieldB = sharedSource.getOutputSchema().getFieldByName(Identifier::parse("attribute_b")).value();
    const auto srcFieldC = sharedSource.getOutputSchema().getFieldByName(Identifier::parse("attribute_c")).value();

    /// Branch A redirects attribute_a -> attribute_a.new via write-read conflict
    const auto branchA = ProjectionLogicalOperator::create(
        sharedSource,
        {{Identifier::parse("attribute_a"),
          AddLogicalFunction{
              FieldAccessLogicalFunction{srcFieldA},
              ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::UINT64), "1"}}},
         {Identifier::parse("attribute_b"),
          AddLogicalFunction{FieldAccessLogicalFunction{srcFieldB}, FieldAccessLogicalFunction{srcFieldA}}},
         {Identifier::parse("attribute_c"), FieldAccessLogicalFunction{srcFieldC}}},
        ProjectionLogicalOperator::Asterisk{false});

    /// Branch B redirects attribute_b -> attribute_b.new via write-read conflict
    const auto branchB = ProjectionLogicalOperator::create(
        sharedSource,
        {{Identifier::parse("attribute_a"),
          AddLogicalFunction{FieldAccessLogicalFunction{srcFieldA}, FieldAccessLogicalFunction{srcFieldB}}},
         {Identifier::parse("attribute_b"),
          AddLogicalFunction{
              FieldAccessLogicalFunction{srcFieldB},
              ConstantValueLogicalFunction{DataTypeProvider::provideDataType(DataType::Type::UINT64), "2"}}},
         {Identifier::parse("attribute_c"), FieldAccessLogicalFunction{srcFieldC}}},
        ProjectionLogicalOperator::Asterisk{false});

    const auto unionOp = UnionLogicalOperator::create({branchA, branchB});
    const auto sinkOp = SinkLogicalOperator::create(unionOp, sinkDescriptor);
    const LogicalPlan plan{QueryId{1}, {sinkOp}};

    const auto annotated = DecideFieldMappings{}.apply(plan);
    const auto annotatedUnion = annotated.getRootOperators().at(0).getChildren().at(0);
    const auto annotatedBranchA = annotatedUnion.getChildren().at(0);
    const auto annotatedBranchB = annotatedUnion.getChildren().at(1);

    /// Shared source pointer identity across the diamond must remain intact
    EXPECT_EQ(annotatedBranchA.getChildren().at(0), annotatedBranchB.getChildren().at(0));

    const auto mapA = annotatedBranchA.getTraitSet().get<FieldMappingTrait>();
    EXPECT_EQ(
        mapA->getMapping(annotatedBranchA.getOutputSchema().getFieldByName(Identifier::parse("attribute_a"))->unbound()).value(),
        QualifiedIdentifier::create(Identifier::parse("attribute_a"), Identifier::parse("new")));
    EXPECT_EQ(
        mapA->getMapping(annotatedBranchA.getOutputSchema().getFieldByName(Identifier::parse("attribute_b"))->unbound()).value(),
        QualifiedIdentifier::create(Identifier::parse("attribute_b")));

    const auto mapB = annotatedBranchB.getTraitSet().get<FieldMappingTrait>();
    EXPECT_EQ(
        mapB->getMapping(annotatedBranchB.getOutputSchema().getFieldByName(Identifier::parse("attribute_a"))->unbound()).value(),
        QualifiedIdentifier::create(Identifier::parse("attribute_a")));
    EXPECT_EQ(
        mapB->getMapping(annotatedBranchB.getOutputSchema().getFieldByName(Identifier::parse("attribute_b"))->unbound()).value(),
        QualifiedIdentifier::create(Identifier::parse("attribute_b"), Identifier::parse("new")));

    /// Union normalizes all output fields back to canonical names regardless of branch-local .new redirections
    const auto mapUnion = annotatedUnion.getTraitSet().get<FieldMappingTrait>();
    for (const auto* name : {"attribute_a", "attribute_b", "attribute_c"})
    {
        const auto id = Identifier::parse(name);
        EXPECT_EQ(
            mapUnion->getMapping(annotatedUnion.getOutputSchema().getFieldByName(id)->unbound()).value(), QualifiedIdentifier::create(id));
    }
}
}

}

/// NOLINTEND(bugprone-unchecked-optional-access)
