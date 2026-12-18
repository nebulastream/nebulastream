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

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <DataTypes/UnboundField.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Static/AsyncOperatorDecompositionRule.hpp>
#include <Rules/Static/DecideFieldMappings.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/HandoffSinkConfig.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <ErrorHandling.hpp>
#include <OptimizerTestUtils.hpp>
#include <QueryOptimizerAsyncConfiguration.hpp>

namespace NES
{
class AsyncDecompositionTest : public ::testing::Test
{
protected:
    OptimizerTestUtils utils;

    LogicalOperator input(const std::vector<std::string>& fields) { return placed(utils.createSource("input", fields)); }

    LogicalPlan outputPlan(const LogicalOperator& op, const std::vector<std::string>& fields)
    {
        return utils.createPlan(utils.createSink(op, "output", fields));
    }

    static LogicalPlan decompose(LogicalPlan plan) { return decompose(std::move(plan), {std::nullopt, std::nullopt}); }

    static LogicalPlan decompose(LogicalPlan plan, QueryOptimizerAsyncConfiguration config)
    {
        const AsyncOperatorDecompositionRule rule{std::move(config), OptimizerTestUtils::createCatalog()};
        return rule.apply(std::move(plan));
    }

    static Field field(const LogicalOperator& op, const std::string& name)
    {
        const auto result = op.getOutputSchema().getFieldByName(Identifier::parse(name));
        PRECONDITION(result.has_value(), "Missing field {} in test fixture", name);
        return *result;
    }

    static LogicalOperator placed(const LogicalOperator& op) { return placed(op, Host{"localhost"}); }

    static LogicalOperator placed(const LogicalOperator& op, Host host)
    {
        const Schema<UnqualifiedUnboundField, Ordered> fields{op.getOutputSchema() | RangeUnbinder{}};
        auto traits = op.getTraitSet();
        traits.insert(PlacementTrait{std::move(host)});
        traits.insert(MemoryLayoutTypeTrait{MemoryLayoutType::ROW_LAYOUT});
        traits.insert(FieldOrderingTrait{fields});
        const auto result = op.withTraitSet(std::move(traits));
        return result.getTraitSet().contains<FieldMappingTrait>() ? result : DecideFieldMappings::withInferredFieldMapping(result);
    }

    static LogicalOperator projectField(const LogicalOperator& child, const std::string& name, const std::string& alias)
    {
        return projectField(child, name, alias, Host{"localhost"});
    }

    static LogicalOperator projectField(const LogicalOperator& child, const std::string& name, const std::string& alias, Host host)
    {
        const auto projection = ProjectionLogicalOperator::create(
            child,
            {{Identifier::parse(alias), FieldAccessLogicalFunction{field(child, name)}}},
            ProjectionLogicalOperator::Asterisk{false});
        return placed(projection, std::move(host));
    }

    static void expectHandoff(
        const LogicalPlan& lowered, const LogicalOperator& source, const TypedLogicalOperator<SourceDescriptorLogicalOperator>& asyncSource)
    {
        ASSERT_EQ(lowered.getRootOperators().size(), 2);
        const auto& descriptor = asyncSource->getSourceDescriptor();
        const auto& config = descriptor.getPluginData().getAs<AsyncSourceConfig>();
        const auto handoff = lowered.getRootOperators().front().getAs<SinkLogicalOperator>();
        ASSERT_TRUE(handoff->getChild().tryGetAs<SourceDescriptorLogicalOperator>().has_value());
        EXPECT_EQ(
            handoff->getChild().getAs<SourceDescriptorLogicalOperator>()->getSourceDescriptor(),
            source.getAs<SourceDescriptorLogicalOperator>()->getSourceDescriptor());
        const auto outputSink = lowered.getRootOperators().back().getAs<SinkLogicalOperator>();
        EXPECT_EQ(outputSink->getChild(), asyncSource);
        const auto sinkDescriptor = handoff->getSinkDescriptor();
        if (!sinkDescriptor.has_value())
        {
            FAIL() << "The handoff sink has no descriptor";
        }
        EXPECT_EQ(sinkDescriptor->getHost(), descriptor.getHost());
        EXPECT_EQ(sinkDescriptor->getPluginData().getAs<HandoffSinkConfig>().channel, config.channel);
        const auto sinkSchema = std::get<std::shared_ptr<const Schema<UnqualifiedUnboundField, Ordered>>>(sinkDescriptor->getSchema());
        ASSERT_NE(sinkSchema, nullptr);
        EXPECT_EQ(*sinkSchema, config.calls.getInputSchema());
    }

    static auto asyncSources(const LogicalPlan& plan)
    {
        auto sources = getOperatorByType<SourceDescriptorLogicalOperator>(plan);
        std::unordered_set<LogicalOperator> visited;
        std::erase_if(
            sources,
            [&visited](const auto& source)
            { return source->getSourceDescriptor().getSourceType() != Identifier::parse("Async") || !visited.insert(source).second; });
        return sources;
    }
};
}
