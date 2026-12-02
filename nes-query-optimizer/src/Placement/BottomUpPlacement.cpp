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

#include <Placement/BottomUpPlacement.hpp>

#include <algorithm>
#include <array>
#include <cstddef>
#include <optional>
#include <queue>
#include <ranges>
#include <span>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Util/Logger/Logger.hpp>
#include <Util/Overloaded.hpp>
#include <Util/PlanRenderer.hpp>
#include <fmt/format.h>
#include <fmt/ranges.h>
#include <highs/interfaces/highs_c_api.h>
#include <util/HighsInt.h>
#include <ErrorHandling.hpp>
#include <NetworkTopology.hpp>
#include <WorkerConfig.hpp>
#include <scope_guard.hpp>

namespace NES
{
namespace
{
size_t operatorCapacityDemand(const LogicalOperator& op)
{
    if (op.tryGetAs<SourceDescriptorLogicalOperator>())
    {
        return 0;
    }
    if (op.tryGetAs<SinkLogicalOperator>())
    {
        return 0;
    }
    return 1;
}

std::vector<LogicalOperator> collectOperators(std::span<const LogicalOperator> roots)
{
    std::vector<LogicalOperator> operators;
    std::unordered_set<LogicalOperator> visited;
    std::queue<LogicalOperator> queue;
    for (const auto& root : roots)
    {
        if (visited.insert(root).second)
        {
            queue.push(root);
        }
    }
    while (!queue.empty())
    {
        auto current = std::move(queue.front());
        queue.pop();
        for (const auto& child : current.getChildren())
        {
            if (visited.insert(child).second)
            {
                queue.push(child);
            }
        }
        operators.push_back(std::move(current));
    }
    return operators;
}

LogicalPlan addPlacementTrait(LogicalPlan plan, const std::unordered_map<LogicalOperator, NetworkTopology::NodeId>& placement)
{
    PlanVisitor<> visitor{
        [&placement](const LogicalOperator& op, std::vector<LogicalOperator> children) -> PlanVisitor<>::UpResult
        {
            auto oldTraitSet = op.getTraitSet();
            /// USED_IN_DEBUG suppresses "unused variable" warnings when NO_ASSERT is defined.
            /// addedTrait is only referenced by the INVARIANT below; when NO_ASSERT is active,
            /// INVARIANT becomes a no-op, making addedTrait unreferenced — hence [[maybe_unused]].
            USED_IN_DEBUG auto addedTrait = oldTraitSet.tryInsert(PlacementTrait(placement.at(op)));
            INVARIANT(addedTrait, "There should not have been a placement trait");
            return op.withTraitSet(std::move(oldTraitSet)).withChildren(std::move(children));
        }};
    return visitor.apply(std::move(plan));
}

constexpr auto MODEL_STATUS_STRINGS = std::to_array<std::string_view>(
    {"Not Set",
     "Load Error",
     "Model Error",
     "Presolve Error",
     "Solve Error",
     "Postsolve Error",
     "Model Empty",
     "Optimal",
     "Infeasible",
     "Primal Infeasible or Unbounded",
     "Unbounded",
     "Bound on Objective Reached",
     "Target for Objective Reached",
     "Time Limit Reached",
     "Iteration Limit Reached",
     "Solution Limit Reached",
     "Interrupt",
     "Unknown"});

constexpr void checkError(HighsInt status, void* highs)
{
    if (status == kHighsStatusError)
    {
        if (highs != nullptr)
        {
            auto status = Highs_getModelStatus(highs);
            throw UnknownException("Highs Failed with an error: {}", MODEL_STATUS_STRINGS.at(status));
        }
        throw UnknownException("Highs Failed with an unknown error: {}");
    }

    if (status == kHighsStatusWarning)
    {
        if (highs != nullptr)
        {
            auto status = Highs_getModelStatus(highs);
            NES_WARNING("Highs Warning: {}", MODEL_STATUS_STRINGS.at(status));
            return;
        }
        NES_WARNING("Highs produced a warning without context");
        return;
    }
    INVARIANT(status == kHighsStatusOk, "Highs returned an unexpected status: {}", status);
}

void validatePlan(const NetworkTopology& topology, std::span<const LogicalOperator> operators)
{
    std::vector<std::string> errors;
    for (const auto& op : operators)
    {
        if (auto sourceOperator = op.tryGetAs<SourceDescriptorLogicalOperator>())
        {
            if (auto placement = sourceOperator->get().getSourceDescriptor().getHost(); !topology.contains(placement))
            {
                errors.emplace_back(
                    fmt::format("{} was placed on non-existing worker '{}'", sourceOperator->explain(ExplainVerbosity::Short), placement));
            }
        }
        if (auto sinkOperator = op.tryGetAs<SinkLogicalOperator>())
        {
            const auto& sinkDescriptorOpt = sinkOperator->get().getSinkDescriptor();
            if (sinkDescriptorOpt.has_value())
            {
                if (auto placement = sinkDescriptorOpt->getHost(); !topology.contains(placement))
                {
                    errors.emplace_back(
                        fmt::format(
                            "{} was placed on non-existing worker '{}'", sinkOperator->explain(ExplainVerbosity::Short), placement));
                }
            }
        }
    }

    if (!errors.empty())
    {
        throw PlacementFailure(fmt::format("Found errors in query plan:\n{}", fmt::join(errors, "\n")));
    }
    std::stringstream os;
    renderTopology(topology, os);
    NES_DEBUG("Performing Operator Placement on: {}", os.str());
}

/// Verify that every source can reach its root sink(s) via the network topology.
/// This check runs before the ILP solver so that missing paths produce a clear error
/// instead of a generic "placement is not possible" from the solver.
void validateConnectivity(const NetworkTopology& topology, const LogicalPlan& plan)
{
    std::vector<std::string> errors;
    for (const auto& root : plan.getRootOperators())
    {
        auto sinkOperator = root.getAs<SinkLogicalOperator>().get();
        const auto& sinkDescriptorOpt = sinkOperator.getSinkDescriptor();
        INVARIANT(sinkDescriptorOpt, "BUG: sink operator must have a sink descriptor");
        auto sinkHost = sinkDescriptorOpt->getHost();

        for (const auto& op : collectOperators(std::span{&root, 1}))
        {
            if (auto sourceOperator = op.tryGetAs<SourceDescriptorLogicalOperator>())
            {
                auto sourceHost = sourceOperator->get().getSourceDescriptor().getHost();
                if (topology.findPaths(sinkHost, sourceHost, NetworkTopology::Upstream).empty())
                {
                    errors.emplace_back(fmt::format("No path from source worker '{}' to sink worker '{}'", sourceHost, sinkHost));
                }
            }
        }
    }

    if (!errors.empty())
    {
        throw PlacementFailure(fmt::format("Query cannot be placed because the topology is not connected:\n{}", fmt::join(errors, "\n")));
    }
}

/// Shared state for the ILP placement model
struct PlacementModel
{
    void* highs;
    std::unordered_map<LogicalOperator, std::unordered_map<NetworkTopology::NodeId, int>> operatorPlacementMatrix;
    std::vector<std::pair<LogicalOperator, NetworkTopology::NodeId>> reverseIndex;
};

/// Create HiGHS instance with solver options
PlacementModel createPlacementModel()
{
    auto* highs = Highs_create();
    checkError(Highs_setBoolOptionValue(highs, "output_flag", 0), highs);
    checkError(Highs_changeObjectiveSense(highs, kHighsObjSenseMinimize), highs);
    checkError(Highs_setBoolOptionValue(highs, "log_to_console", 0), highs);
    checkError(Highs_setDoubleOptionValue(highs, "time_limit", 5.0), highs); /// NOLINT(readability-magic-numbers) 5 second time limit
    checkError(Highs_setDoubleOptionValue(highs, "mip_rel_gap", 0.01), highs); /// NOLINT(readability-magic-numbers) 1% optimality gap
    /// Run fully on the calling thread: disable parallel code paths and prevent the HiGHS task
    /// executor from spawning any worker threads.
    checkError(Highs_setStringOptionValue(highs, "parallel", "off"), highs);
    checkError(Highs_setIntOptionValue(highs, "threads", 1), highs);
    return PlacementModel{.highs = highs, .operatorPlacementMatrix = {}, .reverseIndex = {}};
}

///         x₁   x₂   x₃  ... (variables/columns)
///       ┌────┬────┬────┐
/// row 1 │ a₁₁│ a₁₂│ a₁₃│  ≤ b₁  (constraint 1)
/// row 2 │ a₂₁│ a₂₂│ a₂₃│  ≤ b₂  (constraint 2)
/// row 3 │ a₃₁│ a₃₂│ a₃₃│  ≤ b₃  (constraint 3)
///       └────┴────┴────┘
///
/// You have variables: placement[op1][node1], placement[op1][node2], etc.
/// Each of these becomes a COLUMN in the matrix.
/// Each row is a constraint lowerBound <= x1*ar1 + x2*ar2 + ... + <= upperBound
/// Where lowerBound and upperBound for columns restrict the values of individual variables, i.e., placement of a operator on a node.
///
/// Example with 2 operators, 3 nodes = 6 variables = 6 columns:
///   p[0][0] p[0][1] p[0][2] p[1][0] p[1][1] p[1][2]
///      ↓       ↓       ↓       ↓       ↓       ↓
///    col 0   col 1   col 2   col 3   col 4   col 5
///
/// operatorPlacementMatrix maps from (operator, node) to column index.
/// If an operator o is placed on a node n then placementMatrix[o][n] = true
void addPlacementVariables(PlacementModel& model, std::span<const LogicalOperator> operators, const NetworkTopology& topology)
{
    for (const LogicalOperator& op : operators)
    {
        auto& nodeIndices = model.operatorPlacementMatrix[op];
        for (const NetworkTopology::NodeId& node : topology | std::views::keys)
        {
            auto index = static_cast<int>(model.reverseIndex.size());
            nodeIndices[node] = index;
            /// By default we allow placement on every node. we allow values from (0,1) and limit the solution to integers which gives us
            /// exactly {0,1}. Thus if a variable is set to 0 `op` is not placed on `node` and vice versa.
            checkError(Highs_addCol(model.highs, index, 0, 1, 0, nullptr, nullptr), model.highs);
            checkError(Highs_changeColIntegrality(model.highs, index, kHighsVarTypeInteger), model.highs);
            model.reverseIndex.emplace_back(op, node);
        }
    }
}

/// Constraint: Each operator assigned to exactly one node
void addExactlyOneNodeConstraint(PlacementModel& model, std::span<const LogicalOperator> operators, const NetworkTopology& topology)
{
    for (const LogicalOperator& op : operators)
    {
        std::vector<int> index;
        std::vector<double> value;
        index.reserve(topology.size());
        value.reserve(topology.size());

        const auto& nodeIndices = model.operatorPlacementMatrix.at(op);
        for (const NetworkTopology::NodeId& nodeId : topology | std::views::keys)
        {
            index.push_back(nodeIndices.at(nodeId));
            value.push_back(1.0);
        }
        checkError(Highs_addRow(model.highs, 1.0, 1.0, static_cast<HighsInt>(index.size()), index.data(), value.data()), model.highs);
    }
}

/// Constraint: Node capacity limits
void addCapacityConstraints(
    PlacementModel& model,
    std::span<const LogicalOperator> operators,
    const NetworkTopology& topology,
    const std::unordered_map<NetworkTopology::NodeId, Capacity>& maxOperators)
{
    for (const auto& nodeId : topology | std::views::keys)
    {
        std::visit(
            Overloaded{
                [](const CapacityKind::Unlimited&) { /* no constraint needed */ },
                [&](const CapacityKind::Limited& lim)
                {
                    std::vector<int> index;
                    std::vector<double> value;
                    for (const LogicalOperator& op : operators)
                    {
                        index.push_back(model.operatorPlacementMatrix.at(op).at(nodeId));
                        value.push_back(static_cast<double>(operatorCapacityDemand(op)));
                    }
                    checkError(
                        Highs_addRow(
                            model.highs,
                            0,
                            static_cast<double>(lim.value),
                            static_cast<HighsInt>(index.size()),
                            index.data(),
                            value.data()),
                        model.highs);
                }},
            maxOperators.at(nodeId));
    }
}

/// Constraint: Fix source operators to their host nodes
void addSourcePlacementConstraints(PlacementModel& model, std::span<const LogicalOperator> operators)
{
    for (const LogicalOperator& op : operators)
    {
        if (auto sourceOperator = op.tryGetAs<SourceDescriptorLogicalOperator>())
        {
            auto placement = sourceOperator->get().getSourceDescriptor().getHost();
            const size_t var = model.operatorPlacementMatrix.at(op).at(placement);
            checkError(Highs_changeColBounds(model.highs, static_cast<HighsInt>(var), 1.0, 1.0), model.highs);
        }
    }
}

/// Constraint: Fix sink operators to their host nodes
void addSinkPlacementConstraint(PlacementModel& model, const LogicalPlan& logicalPlan)
{
    for (const auto& root : logicalPlan.getRootOperators())
    {
        auto sinkOperator = root.getAs<SinkLogicalOperator>().get();
        const auto& sinkDescriptorOpt = sinkOperator.getSinkDescriptor();
        INVARIANT(sinkDescriptorOpt, "BUG: sink operator must have a sink descriptor");
        auto sinkPlacement = sinkDescriptorOpt->getHost();

        const auto sinkVar = model.operatorPlacementMatrix.at(root).at(sinkPlacement);
        checkError(Highs_changeColBounds(model.highs, sinkVar, 1.0, 1.0), model.highs);
    }
}

/// Constraint: Parent-child placement must respect network connectivity
void addConnectivityConstraints(PlacementModel& model, std::span<const LogicalOperator> operators, const NetworkTopology& topology)
{
    for (const LogicalOperator& op : operators)
    {
        for (const LogicalOperator& child : op.getChildren())
        {
            for (const NetworkTopology::NodeId& nodeId1 : topology | std::views::keys)
            {
                for (const NetworkTopology::NodeId& nodeId2 : topology | std::views::keys)
                {
                    if (nodeId1 != nodeId2 && topology.findPaths(nodeId1, nodeId2, NetworkTopology::Upstream).empty())
                    {
                        /// Cannot place parent at n1 and child at n2 if no path
                        std::array<int, 2> index{
                            model.operatorPlacementMatrix.at(op).at(nodeId1), model.operatorPlacementMatrix.at(child).at(nodeId2)};
                        std::array values{1.0, 1.0};
                        checkError(Highs_addRow(model.highs, 0, 1.0, index.size(), index.data(), values.data()), model.highs);
                    }
                }
            }
        }
    }
}

/// Objective: minimize the sum of distances for all operator placements to their descendant sources
void addDistanceObjective(PlacementModel& model, std::span<const LogicalOperator> operators, const NetworkTopology& topology)
{
    for (const LogicalOperator& op : operators)
    {
        const auto descendants = collectOperators(std::span{&op, 1});
        for (const auto& nodeId : topology | std::views::keys)
        {
            size_t distanceFromSource = 0;
            for (const auto& child : descendants)
            {
                if (auto sourceOp = child.tryGetAs<SourceDescriptorLogicalOperator>())
                {
                    const auto placement = sourceOp->get().getSourceDescriptor().getHost();
                    const auto paths = topology.findPaths(nodeId, placement, NetworkTopology::Upstream);
                    if (paths.empty())
                    {
                        /// Source is unreachable. The distance does not matter as prior constraint would rule out this placement anyways.
                        break;
                    }

                    distanceFromSource += std::ranges::min(paths, {}, [](const auto& path) { return path.path.size(); }).path.size();
                }
            }

            const auto var = model.operatorPlacementMatrix.at(op).at(nodeId);
            checkError(Highs_changeColCost(model.highs, var, static_cast<double>(distanceFromSource)), model.highs);
        }
    }
}

/// Run the solver and extract the placement result
std::optional<std::unordered_map<LogicalOperator, NetworkTopology::NodeId>> extractPlacement(PlacementModel& model)
{
    checkError(Highs_run(model.highs), model.highs);

    HighsInt primalStatus = 0;
    checkError(Highs_getIntInfoValue(model.highs, "primal_solution_status", &primalStatus), model.highs);

    const auto modelStatus = Highs_getModelStatus(model.highs);
    if (modelStatus == kHighsModelStatusOptimal || modelStatus == kHighsModelStatusTimeLimit || modelStatus == kHighsModelStatusInterrupt)
    {
        std::vector<double> solution(model.reverseIndex.size());
        checkError(Highs_getSolution(model.highs, solution.data(), nullptr, nullptr, nullptr), model.highs);
        auto placement = std::views::zip(model.reverseIndex, solution)
            | std::views::filter([](const auto& placementAndSolution) { return std::get<1>(placementAndSolution) == 1.0; })
            | std::views::keys | std::ranges::to<std::unordered_map<LogicalOperator, NetworkTopology::NodeId>>();

        if (modelStatus == kHighsModelStatusTimeLimit || modelStatus == kHighsModelStatusInterrupt)
        {
            NES_WARNING("Found suboptimal solution for bottom-up placement")
        }
        return placement;
    }

    return std::nullopt;
}

std::optional<std::unordered_map<LogicalOperator, NetworkTopology::NodeId>> solvePlacement(
    const LogicalPlan& logicalPlan,
    std::span<const LogicalOperator> operators,
    const NetworkTopology& topology,
    const std::unordered_map<NetworkTopology::NodeId, Capacity>& maxOperators)
{
    auto model = createPlacementModel();
    SCOPE_EXIT
    {
        Highs_destroy(model.highs);
    };

    addPlacementVariables(model, operators, topology);
    addExactlyOneNodeConstraint(model, operators, topology);
    addCapacityConstraints(model, operators, topology, maxOperators);
    addSourcePlacementConstraints(model, operators);
    addSinkPlacementConstraint(model, logicalPlan);
    addConnectivityConstraints(model, operators, topology);
    addDistanceObjective(model, operators, topology);
    return extractPlacement(model);
}
}

void BottomUpOperatorPlacer::apply(LogicalPlan& logicalPlan)
{
    const auto topology = workerCatalog->getTopology();
    const auto operators = collectOperators(logicalPlan.getRootOperators());
    validatePlan(topology, operators);
    validateConnectivity(topology, logicalPlan);

    const auto maxOperators = topology | std::views::keys
        | std::views::transform([&](const auto& nodeId) -> std::pair<NetworkTopology::NodeId, Capacity>
                                { return {nodeId, workerCatalog->getWorker(nodeId).value().maxOperators}; })
        | std::ranges::to<std::unordered_map<NetworkTopology::NodeId, Capacity>>();

    const auto placement = solvePlacement(logicalPlan, operators, topology, maxOperators);

    if (!placement)
    {
        throw PlacementFailure("Placement is not possible under the given capacity constraints");
    }
    logicalPlan = addPlacementTrait(std::move(logicalPlan), *placement);
}

}
