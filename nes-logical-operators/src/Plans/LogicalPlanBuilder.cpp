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
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Functions/UnboundFieldAccessLogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Iterators/BFSIterator.hpp>
#include <Operators/AsOfJoinLogicalOperator.hpp>
#include <Operators/EventTimeWatermarkAssignerLogicalOperator.hpp>
#include <Operators/InferModelNameLogicalOperator.hpp>
#include <Operators/UDFLogicalOperator.hpp>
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
#include <Plans/LogicalPlan.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Util/Common.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Overloaded.hpp>
#include <WindowTypes/Measures/TimeCharacteristic.hpp>
#include <WindowTypes/Types/TimeBasedWindowType.hpp>
#include <ErrorHandling.hpp>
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
    Identifier anonymousSourceType,
    Schema<UnqualifiedUnboundField, Ordered> schema,
    std::unordered_map<Identifier, std::string> sourceConfig,
    std::unordered_map<Identifier, std::string> parserConfig)
{
    return LogicalPlan(
        INVALID_QUERY_ID,
        {AnonymousSourceLogicalOperator::create(
            std::move(anonymousSourceType), std::move(schema), std::move(sourceConfig), std::move(parserConfig))});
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

LogicalPlan LogicalPlanBuilder::addTableUdf(Identifier udfName, const LogicalPlan& childPlan)
{
    NES_TRACE("LogicalPlanBuilder: add table-valued UDF {} to query plan", udfName);
    return promoteOperatorToRoot(childPlan, TypedLogicalOperator<UDFLogicalOperator>{udfName.asCanonicalString()});
}

LogicalPlan LogicalPlanBuilder::addSink(Identifier sinkName, const LogicalPlan& queryPlan)
{
    return promoteOperatorToRoot(queryPlan, SinkLogicalOperator::create(std::move(sinkName)));
}

LogicalPlan LogicalPlanBuilder::addAnonymousSink(
    Identifier type,
    std::optional<Schema<UnqualifiedUnboundField, Ordered>> schema,
    std::unordered_map<Identifier, std::string> sinkConfig,
    std::unordered_map<Identifier, std::string> formatConfig,
    const LogicalPlan& queryPlan)
{
    return promoteOperatorToRoot(
        queryPlan,
        AnonymousSinkLogicalOperator::create(std::move(type), std::move(schema), std::move(sinkConfig), std::move(formatConfig)));
}

namespace
{
/// The name of the time field that `function` reads, if it reads a field.
std::optional<Identifier> timeFieldName(const LogicalFunction& function)
{
    if (const auto unbound = function.tryGetAs<UnboundFieldAccessLogicalFunction>())
    {
        return unbound.value()->getFieldName();
    }
    if (const auto bound = function.tryGetAs<FieldAccessLogicalFunction>())
    {
        return bound.value()->getField().getLastName();
    }
    return std::nullopt;
}

/// True if every path that carries watermarks from the sources to this operator passes a watermark assigner on the requested
/// time field (`timeField`; nullopt for ingestion time) or an operator that emits watermarks itself (a window aggregation or
/// a window join, which got their assigners when they were built).
/// - An assigner on another field does not count: its watermark measures another time (e.g. the tracking time of a join's
///   TIME clause, when the window after it groups by a frame number), and the window would compare its own timestamps with it.
/// - For the same reason, a window aggregation counts only for a window on its window start (also renamed), the watermark of its output.
/// - The table side of a stream-table join or the right side of an ASOF join does not carry watermarks to the join's output:
///   the output keeps the stream (left) side's watermark; the other side only decides when stream rows are probed.
bool watermarksReach(const LogicalOperator& op, const std::optional<Identifier>& timeField)
{
    if (const auto eventTime = op.tryGetAs<EventTimeWatermarkAssignerLogicalOperator>())
    {
        return timeField.has_value() and timeFieldName(eventTime.value()->getOnField()) == timeField;
    }
    if (op.tryGetAs<IngestionTimeWatermarkAssignerLogicalOperator>())
    {
        return not timeField.has_value();
    }
    if (const auto aggregation = op.tryGetAs<WindowedAggregationLogicalOperator>())
    {
        return not timeField.has_value()
            or aggregation.value()->getWindowStartField().getFullyQualifiedName() == QualifiedIdentifierBase<1>{*timeField};
    }
    if (const auto projection = op.tryGetAs<ProjectionLogicalOperator>(); projection.has_value() and timeField.has_value())
    {
        /// A renamed field is the same time. This must not get an assigner after a window aggregation: many of its buffers are empty, and an
        /// assigner gives these the watermark zero, so that the watermark would go back.
        for (const auto& [name, function] : projection.value()->getUnboundProjections())
        {
            if (name == *timeField)
            {
                const auto original = timeFieldName(function);
                return original.has_value() and watermarksReach(projection.value()->getChild(), original);
            }
        }
    }
    if (op.tryGetAs<JoinLogicalOperator>())
    {
        return true;
    }
    if (const auto streamTableJoin = op.tryGetAs<StreamTableJoinLogicalOperator>())
    {
        return watermarksReach(streamTableJoin.value()->getBothChildren()[0], timeField);
    }
    if (const auto asOfJoin = op.tryGetAs<AsOfJoinLogicalOperator>())
    {
        return watermarksReach(asOfJoin.value()->getBothChildren()[0], timeField);
    }
    const auto children = op.getChildren();
    return not children.empty()
        and std::ranges::all_of(children, [&timeField](const LogicalOperator& child) { return watermarksReach(child, timeField); });
}
}

LogicalPlan LogicalPlanBuilder::checkAndAddWatermarkAssigner(LogicalPlan queryPlan, const Windowing::TimeCharacteristic& timeCharacteristic)
{
    NES_TRACE("LogicalPlanBuilder: checkAndAddWatermarkAssigner for a (sub)query plan");
    /// Before, any assigner anywhere in the plan suppressed this one. A window after a stream-table join whose table subquery
    /// contains a window then got no assigner, and its watermark stayed at zero until the end of the stream.
    const auto timeField = std::visit(
        [](const auto& unboundBound)
        {
            return std::visit(
                Overloaded{
                    [](const Windowing::IngestionTimeCharacteristic&) -> std::optional<Identifier> { return std::nullopt; },
                    [](const auto& eventTime) -> std::optional<Identifier> { return timeFieldName(eventTime.field); }},
                unboundBound);
        },
        timeCharacteristic);
    if (not std::ranges::all_of(
            queryPlan.getRootOperators(), [&timeField](const LogicalOperator& root) { return watermarksReach(root, timeField); }))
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
