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

#include <Placement/BottomUpPlacement.hpp>
#include <Placement/FaultTolerancePlacement.hpp>
#include <Placement/QueryDecomposition.hpp>
#include <RegionAssignment.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Util/Pointers.hpp>
#include <DistributedLogicalPlan.hpp>

namespace NES
{
DistributedLogicalPlan OperatorPlacer::place(LogicalPlan plan) const
{
    BottomUpOperatorPlacer(copyPtr(workerCatalog)).apply(plan);

    RegionAssignment regionAssignment;
    if (addFaultTolerance)
    {
        regionAssignment = FTPlacer(
                               copyPtr(workerCatalog),
                               defaultQueryOptimization.defaultFTStrategy.getValue(),
                               defaultQueryOptimization.lastRegionBackupLogging.getValue())
                               .apply(plan);
    }
    else
    {
        RegionAssignment::RegionId noFtRegion = 0;
        for (auto& worker : workerCatalog->getAllWorkers())
        {
            regionAssignment.assignNode(worker.host, noFtRegion);
        }
        regionAssignment.setStrategy(noFtRegion, RegionStrategy::DEDUPLICATE_ONLY);
    }

    return QueryDecomposer(copyPtr(workerCatalog), copyPtr(sourceCatalog), copyPtr(sinkCatalog))
        .decompose(plan, regionAssignment, defaultQueryOptimization.network);
}
}
