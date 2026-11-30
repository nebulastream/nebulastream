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

#include <Plans/LogicalPlanBuilder.hpp>

#include <algorithm>
#include <array>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#include <DataTypes/UnboundField.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/AsOfJoinLogicalOperator.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/InferModelNameLogicalOperator.hpp>
#include <Operators/IngestionTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/SelectionLogicalOperator.hpp>
#include <Operators/Sinks/AnonymousSinkLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/AnonymousSourceLogicalOperator.hpp>
#include <Operators/Sources/SourceNameLogicalOperator.hpp>
#include <Operators/StreamTableJoinLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Operators/Windows/Aggregations/WindowAggregationLogicalFunction.hpp>
#include <Operators/Windows/JoinLogicalOperator.hpp>
#include <Operators/Windows/WindowedAggregationLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/SinkConfigSchema.hpp>
#include <Sinks/SinkDescriptor.hpp>
#include <Sources/SourceConfigSchema.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Util/Common.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Overloaded.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>
#include <QueryId.hpp>

namespace NES
{
namespace
{
LogicalPlan promoteOperatorToRoot(const LogicalPlan& plan, const LogicalOperator& newRoot)
{
    auto root = newRoot.withChildrenUnsafe(plan.getRootOperators());
    return LogicalPlan(plan.getQueryId(), {std::move(root)}, plan.getOriginalSql());
}
}

LogicalPlan LogicalPlanBuilder::createLogicalPlan(Identifier logicalSourceName)
{
    NES_TRACE("LogicalPlanBuilder: create query plan for input source  {}", logicalSourceName);
    return LogicalPlan(INVALID_QUERY_ID, {SourceNameLogicalOperator::create(std::move(logicalSourceName))});
}

LogicalPlan LogicalPlanBuilder::createLogicalPlan(
    GeneralSourceConfig generalSourceConfig,
    PluginSourceConfiguration pluginSourceConfig,
    InputFormatterDescriptor pluginInputFormatterConfig,
    Schema<UnqualifiedUnboundField, Ordered> schema)
{
    return LogicalPlan(
        INVALID_QUERY_ID,
        {AnonymousSourceLogicalOperator::create(
            std::move(schema), std::move(generalSourceConfig), std::move(pluginSourceConfig), std::move(pluginInputFormatterConfig))});
}

LogicalPlan LogicalPlanBuilder::addProjection(
    std::vector<ProjectionLogicalOperator::UnboundProjection> projections, bool asterisk, const LogicalPlan& queryPlan)
{
    NES_TRACE("LogicalPlanBuilder: add projection operator to query plan");
    return promoteOperatorToRoot(
        queryPlan, ProjectionLogicalOperator::create(std::move(projections), ProjectionLogicalOperator::Asterisk(asterisk)));
}

LogicalPlan LogicalPlanBuilder::addSelection(LogicalFunction selectionFunction, const LogicalPlan& queryPlan)
{
    NES_TRACE("LogicalPlanBuilder: add selection operator to query plan");
    return promoteOperatorToRoot(queryPlan, SelectionLogicalOperator::create(std::move(selectionFunction)));
}

LogicalPlan LogicalPlanBuilder::addWindowAggregation(
    LogicalPlan queryPlan,
    const Windowing::TimeBasedWindowType& windowType,
    std::vector<WindowedAggregationLogicalOperator::ProjectedAggregation> windowAggs,
    std::vector<UnboundFieldAccessLogicalFunction> onKeys,
    Windowing::TimeCharacteristic timeCharacteristic)
{
    PRECONDITION(not queryPlan.getRootOperators().empty(), "invalid query plan, as the root operator is empty");

    queryPlan = checkAndAddWatermarkAssigner(queryPlan, timeCharacteristic);

    auto keysWithNames = onKeys
        | std::views::transform(
                             [](const UnboundFieldAccessLogicalFunction& key)
                             {
                                 return std::make_pair(
                                     TypedLogicalFunction<UnboundFieldAccessLogicalFunction>{key}, std::make_optional(key.getFieldName()));
                             })
        | std::ranges::to<std::vector>();
    return promoteOperatorToRoot(
        queryPlan,
        WindowedAggregationLogicalOperator::create(
            std::move(keysWithNames), std::move(windowAggs), windowType, std::move(timeCharacteristic)));
}

LogicalPlan LogicalPlanBuilder::addUnion(LogicalPlan leftLogicalPlan, LogicalPlan rightLogicalPlan)
{
    NES_TRACE("LogicalPlanBuilder: unionWith the subQuery to current query plan");
    leftLogicalPlan = addBinaryOperatorAndUpdateSource(UnionLogicalOperator::create(), leftLogicalPlan, rightLogicalPlan);
    return leftLogicalPlan;
}

LogicalPlan LogicalPlanBuilder::addJoin(
    LogicalPlan leftLogicalPlan,
    LogicalPlan rightLogicalPlan,
    const LogicalFunction& joinFunction,
    Windowing::TimeBasedWindowType windowType,
    JoinLogicalOperator::JoinType joinType,
    Windowing::TimeCharacteristic leftCharacteristic,
    Windowing::TimeCharacteristic rightCharacteristic)
{
    /// check if query contain watermark assigner, and add if missing (as default behaviour)
    leftLogicalPlan = checkAndAddWatermarkAssigner(leftLogicalPlan, leftCharacteristic);
    rightLogicalPlan = checkAndAddWatermarkAssigner(rightLogicalPlan, rightCharacteristic);
    auto joinTimeCharacteristicOpt
        = JoinLogicalOperator::createJoinTimeCharacteristic({std::move(leftCharacteristic), std::move(rightCharacteristic)});
    PRECONDITION(joinTimeCharacteristicOpt.has_value(), "Join time characteristics must be either both bound or unbound");


    INVARIANT(!rightLogicalPlan.getRootOperators().empty(), "RootOperators of rightLogicalPlan are empty");
    auto rootOperatorRhs = rightLogicalPlan.getRootOperators().front();

    NES_TRACE("LogicalPlanBuilder: add join operator to query plan");
    leftLogicalPlan = addBinaryOperatorAndUpdateSource(
        JoinLogicalOperator::create(joinFunction, std::move(windowType), joinType, std::move(joinTimeCharacteristicOpt).value()),
        leftLogicalPlan,
        rightLogicalPlan);
    return leftLogicalPlan;
}

LogicalPlan LogicalPlanBuilder::addStreamTableJoin(
    LogicalPlan streamPlan,
    LogicalPlan tablePlan,
    const LogicalFunction& joinFunction,
    std::optional<StreamTableJoinTimeCharacteristics> timeCharacteristics)
{
    if (timeCharacteristics.has_value())
    {
        std::visit(
            [&](const auto& characteristics)
            {
                streamPlan = checkAndAddWatermarkAssigner(streamPlan, characteristics[0]);
                tablePlan = checkAndAddWatermarkAssigner(tablePlan, characteristics[1]);
            },
            timeCharacteristics.value());
    }

    return addBinaryOperatorAndUpdateSource(
        StreamTableJoinLogicalOperator::create(joinFunction, std::move(timeCharacteristics)), streamPlan, tablePlan);
}

LogicalPlan LogicalPlanBuilder::addAsOfJoin(
    LogicalPlan leftPlan,
    LogicalPlan rightPlan,
    const LogicalFunction& joinFunction,
    AsOfJoinTimeCharacteristics timeCharacteristics,
    const bool rightIsTable)
{
    std::visit(
        [&](const auto& characteristics)
        {
            leftPlan = checkAndAddWatermarkAssigner(leftPlan, characteristics[0]);
            rightPlan = checkAndAddWatermarkAssigner(rightPlan, characteristics[1]);
        },
        timeCharacteristics);

    return addBinaryOperatorAndUpdateSource(
        AsOfJoinLogicalOperator::create(joinFunction, std::move(timeCharacteristics), rightIsTable), leftPlan, rightPlan);
}

LogicalPlan LogicalPlanBuilder::addInferModel(Identifier modelName, const LogicalPlan& childPlan)
{
    NES_TRACE("LogicalPlanBuilder: add infer model operator to query plan for model {}", modelName);
    return promoteOperatorToRoot(childPlan, TypedLogicalOperator<InferModelNameLogicalOperator>{modelName.asCanonicalString()});
}

LogicalPlan LogicalPlanBuilder::addSink(Identifier sinkName, const LogicalPlan& queryPlan)
{
    return promoteOperatorToRoot(queryPlan, SinkLogicalOperator::create(std::move(sinkName)));
}

LogicalPlan LogicalPlanBuilder::addAnonymousSink(
    AnonymousSinkSchema sinkSchema,
    GeneralSinkConfig generalSinkConfig,
    PluginSinkConfiguration pluginSinkConfig,
    OutputFormatterDescriptor outputFormatterDescriptor,
    const LogicalPlan& queryPlan)
{
    auto sinkType = pluginSinkConfig.getType();
    return promoteOperatorToRoot(
        queryPlan,
        AnonymousSinkLogicalOperator::create(
            std::move(sinkType),
            std::move(sinkSchema),
            std::move(generalSinkConfig),
            std::move(pluginSinkConfig),
            std::move(outputFormatterDescriptor)));
}

namespace
{
/// True if every path that carries watermarks from the sources to this operator passes a watermark assigner or an operator
/// that emits watermarks itself (a window aggregation or a window join, which got their assigners when they were built).
/// The table side of a stream-table join or of an ASOF join with a table does not carry watermarks to the join's output:
/// the table watermark only decides when stream rows are probed. So an assigner on the table side (e.g. for a window inside
/// the table subquery) does not make the stream side's event time progress.
bool watermarksReach(const LogicalOperator& op)
{
    if (op.tryGetAs<EventTimeWatermarkAssignerLogicalOperator>() or op.tryGetAs<IngestionTimeWatermarkAssignerLogicalOperator>()
        or op.tryGetAs<WindowedAggregationLogicalOperator>() or op.tryGetAs<JoinLogicalOperator>())
    {
        return true;
    }
    if (const auto streamTableJoin = op.tryGetAs<StreamTableJoinLogicalOperator>())
    {
        return watermarksReach(streamTableJoin.value()->getBothChildren()[0]);
    }
    if (const auto asOfJoin = op.tryGetAs<AsOfJoinLogicalOperator>(); asOfJoin and asOfJoin.value()->isRightTable())
    {
        return watermarksReach(asOfJoin.value()->getBothChildren()[0]);
    }
    const auto children = op.getChildren();
    return not children.empty() and std::ranges::all_of(children, watermarksReach);
}
}

LogicalPlan LogicalPlanBuilder::checkAndAddWatermarkAssigner(LogicalPlan queryPlan, const Windowing::TimeCharacteristic& timeCharacteristic)
{
    NES_TRACE("LogicalPlanBuilder: checkAndAddWatermarkAssigner for a (sub)query plan");
    /// Before, any assigner anywhere in the plan suppressed this one. A window after a stream-table join whose table subquery
    /// contains a window then got no assigner, and its watermark stayed at zero until the end of the stream.
    if (not std::ranges::all_of(queryPlan.getRootOperators(), watermarksReach))
    {
        return std::visit(
            [&queryPlan](const auto& unboundBound)
            {
                return std::visit(
                    Overloaded{
                        [&queryPlan](const Windowing::IngestionTimeCharacteristic&)
                        { return promoteOperatorToRoot(queryPlan, IngestionTimeWatermarkAssignerLogicalOperator::create()); },
                        [&queryPlan](const auto& eventTime)
                        {
                            return promoteOperatorToRoot(
                                queryPlan, EventTimeWatermarkAssignerLogicalOperator::create(eventTime.field, eventTime.unit));
                        },
                    },
                    unboundBound);
            },
            timeCharacteristic);
    }
    return queryPlan;
}

LogicalPlan LogicalPlanBuilder::addBinaryOperatorAndUpdateSource(
    const LogicalOperator& operatorNode, const LogicalPlan& leftLogicalPlan, const LogicalPlan& rightLogicalPlan)
{
    auto newRootOperators = std::ranges::views::join(std::array{leftLogicalPlan.getRootOperators(), rightLogicalPlan.getRootOperators()});
    return promoteOperatorToRoot(leftLogicalPlan.withRootOperators(newRootOperators | std::ranges::to<std::vector>()), operatorNode);
}
}
