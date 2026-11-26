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

#include <Runtime/NodeEngineBuilder.hpp>

#include <cstdint>
#include <memory>
#include <utility>
#include <Configuration/WorkerConfiguration.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Listeners/QueryLog.hpp>
#include <Runtime/Allocator/NesDefaultMemoryAllocator.hpp>
#include <Runtime/BufferManager.hpp>
#include <Runtime/NodeEngine.hpp>
#include <Sinks/SinkRuntimeConfiguration.hpp>
#include <Sources/SourceProvider.hpp>
#include <Util/Tracing.hpp>
#include <QueryEngine.hpp>

namespace NES
{


NodeEngineBuilder::NodeEngineBuilder(const WorkerConfiguration& workerConfiguration, std::shared_ptr<StatisticListener> statisticsListener)
    : workerConfiguration(workerConfiguration), statisticsListener(std::move(statisticsListener))
{
}

std::unique_ptr<NodeEngine> NodeEngineBuilder::build(const Host& host)
{
    Tracing::setup(workerConfiguration.tracingEnabled.getValue(), host.getRawValue());

    auto bufferManager = BufferManager::create(
        workerConfiguration.totalMemoryInBytes.getValue(),
        workerConfiguration.unpooledMemoryFraction.getValue(),
        NES::BufferAlignment{static_cast<uint32_t>(workerConfiguration.bufferAlignmentInBytes.getValue())},
        static_cast<uint32_t>(workerConfiguration.defaultQueryExecution.operatorBufferSize.getValue()),
        std::make_shared<NesDefaultMemoryAllocator>());
    auto queryLog = std::make_shared<QueryLog>();

    auto queryEngine = std::make_unique<QueryEngine>(workerConfiguration.queryEngine, statisticsListener, queryLog, bufferManager, host);

    auto sourceProvider = std::make_unique<SourceProvider>(workerConfiguration.defaultMaxInflightBuffers.getValue(), bufferManager);

    const auto& workloadSimulation = workerConfiguration.networkSinkWorkloadSimulation;
    const SinkRuntimeConfiguration sinkRuntimeConfiguration{
        .workloadSimulation = WorkloadSimulationConfiguration{
            .enabled = workloadSimulation.enabled.getValue(),
            .numberOfOrigins = workloadSimulation.numberOfOrigins.getValue(),
            .chunksPerSequence = workloadSimulation.chunksPerSequence.getValue(),
            .outOfOrderRange = workloadSimulation.outOfOrderRange.getValue()}};

    return std::make_unique<NodeEngine>(
        std::move(bufferManager),
        statisticsListener,
        std::move(queryLog),
        std::move(queryEngine),
        std::move(sourceProvider),
        sinkRuntimeConfiguration);
}

}
