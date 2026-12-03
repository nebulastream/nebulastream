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

#include <Plans/BinderTargetTraits.hpp>

#include <expected>
#include <optional>
#include <utility>

#include <Identifiers/Identifiers.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Plans/LogicalPlanBuilder.hpp>
#include <Plugins/BuiltinPlugins.hpp>
#include <Plugins/PluginDescriptor.hpp>
#include <Types/NESType.hpp>
#include <AggregationLogicalFunctionRegistry.hpp>
#include <ErrorHandling.hpp>
#include <LogicalFunctionRegistry.hpp>
#include <LogicalOperatorRegistry.hpp>
#include <SinkConfigSchemaRegistry.hpp>
#include <SourceConfigSchemaRegistry.hpp>

namespace NES
{
namespace
{

void describeBinderTargetTraits(PluginDescriptor& descriptor)
{
    /// Any `NESType` carrying `SourceTypeTrait` (inline anonymous source) can produce a `LogicalPlan` in `FROM`.
    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<RelationalStreamTypeTrait>(
        QualifiedIdentifier::parse("NES.SourceToRelationalStream"),
        [](const NESType& type) -> std::optional<RelationalStreamTypeTrait>
        {
            if (!type.hasTypeTrait<SourceTypeTrait>())
            {
                return std::nullopt;
            }
            return RelationalStreamTypeTrait{
                .toLogicalPlan
                = [](const NESValue& value, const BinderResolutionContext& ctx) -> std::expected<LogicalPlan, Exception>
                {
                    const auto* boundAnonSource = value.tryGetAs<BoundAnonymousSource>();
                    if (boundAnonSource == nullptr)
                    {
                        return std::unexpected{
                            InvalidQuerySyntax("SourceTypeTrait value does not carry a BoundAnonymousSource payload")};
                    }
                    auto resolvedExp = boundAnonSource->resolve(ctx.defaultConfigValues, ctx.configTransformations);
                    if (!resolvedExp.has_value())
                    {
                        return std::unexpected{std::move(resolvedExp).error()};
                    }
                    auto& [generalConfig, pluginConfig, inputFormatter, schema] = *resolvedExp;
                    return LogicalPlanBuilder::createLogicalPlan(
                        std::move(generalConfig), std::move(pluginConfig), std::move(inputFormatter), std::move(schema));
                }};
        }));

    /// Any `NESType` carrying `LogicalOperatorTypeTrait` can produce a `LogicalPlan` in `FROM`.
    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<RelationalStreamTypeTrait>(
        QualifiedIdentifier::parse("NES.LogicalOperatorToRelationalStream"),
        [](const NESType& type) -> std::optional<RelationalStreamTypeTrait>
        {
            if (!type.hasTypeTrait<LogicalOperatorTypeTrait>())
            {
                return std::nullopt;
            }
            return RelationalStreamTypeTrait{
                .toLogicalPlan
                = [](const NESValue& value, const BinderResolutionContext&) -> std::expected<LogicalPlan, Exception>
                {
                    const auto* op = value.tryGetAs<LogicalOperator>();
                    if (op == nullptr)
                    {
                        return std::unexpected{
                            InvalidQuerySyntax("LogicalOperatorTypeTrait value does not carry a LogicalOperator payload")};
                    }
                    return LogicalPlan{QueryId::invalid(), {*op}};
                }};
        }));

    /// Any `NESType` carrying `SinkTypeTrait` (inline anonymous sink) can attach to a `LogicalPlan` in `INTO`.
    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<SinkTargetTypeTrait>(
        QualifiedIdentifier::parse("NES.SinkToSinkTarget"),
        [](const NESType& type) -> std::optional<SinkTargetTypeTrait>
        {
            if (!type.hasTypeTrait<SinkTypeTrait>())
            {
                return std::nullopt;
            }
            return SinkTargetTypeTrait{
                .attachToPlan = [](const NESValue& value, LogicalPlan queryPlan, const BinderResolutionContext& ctx)
                    -> std::expected<LogicalPlan, Exception>
                {
                    const auto* boundAnonSink = value.tryGetAs<BoundAnonymousSink>();
                    if (boundAnonSink == nullptr)
                    {
                        return std::unexpected{
                            InvalidQuerySyntax("SinkTypeTrait value does not carry a BoundAnonymousSink payload")};
                    }
                    auto resolvedExp = boundAnonSink->resolve(ctx.defaultConfigValues, ctx.configTransformations);
                    if (!resolvedExp.has_value())
                    {
                        return std::unexpected{std::move(resolvedExp).error()};
                    }
                    auto& [generalSinkConfig, sinkSchema, pluginSinkConfig, outputFormatterDescriptor] = *resolvedExp;
                    return LogicalPlanBuilder::addAnonymousSink(
                        std::move(sinkSchema),
                        std::move(generalSinkConfig),
                        std::move(pluginSinkConfig),
                        std::move(outputFormatterDescriptor),
                        std::move(queryPlan));
                }};
        }));

    /// Logical functions, aggregation functions, and logical operators accept SQL expression arguments
    /// when invoked inside a query clause.
    descriptor.externalTraitRules.push_back(provideExternalTypeTraitRule<SqlExpressionArgumentsTypeTrait>(
        QualifiedIdentifier::parse("NES.LogicalCallableExpressionArguments"),
        [](const NESType& type) -> std::optional<SqlExpressionArgumentsTypeTrait>
        {
            if (type.hasTypeTrait<LogicalFunctionTypeTrait>() || type.hasTypeTrait<AggregationLogicalFunctionTypeTrait>())
            {
                return SqlExpressionArgumentsTypeTrait{.treatBareIdentifiersAsFieldAccess = true};
            }
            if (type.hasTypeTrait<LogicalOperatorTypeTrait>())
            {
                return SqlExpressionArgumentsTypeTrait{.treatBareIdentifiersAsFieldAccess = false};
            }
            return std::nullopt;
        }));
}

/// NOLINTNEXTLINE(bugprone-throwing-static-initialization)
const auto collectedBinderTargetTraits = []
{
    BuiltinPlugins::instance().addDescriber(&describeBinderTargetTraits);
    return 0;
}();

}
}
