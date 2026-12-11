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

#include <Phases/OperatorPlacer.hpp>

#include <unordered_map>
#include <vector>

#include <Identifiers/Identifiers.hpp>
#include <Placement/BottomUpPlacement.hpp>
#include <Placement/QueryDecomposition.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Static/AsyncOperatorDecompositionRule.hpp>

namespace NES
{
std::unordered_map<Host, std::vector<LogicalPlan>> OperatorPlacer::place(LogicalPlan plan) const
{
    const auto topology = catalog->getPlacementTopology();
    BottomUpOperatorPlacer{topology}.apply(plan);
    plan = AsyncOperatorDecompositionRule{defaultQueryOptimization.async, catalog}.apply(std::move(plan));

    return QueryDecomposer{catalog, topology, defaultQueryOptimization.network}.decompose(plan);
}
}
