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

#include <nes-coordinator-bridge/coordinator.h>
#include <rust/cxx.h>

#include <Config/Topology.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Identifiers/Identifier.hpp>
#include <Model/ConfigurationOverride.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <QueryOptimizerConfiguration.hpp>

namespace NES
{

/// The workers that run the sources and sinks of one test file.
struct Placement
{
    Identifier sources;
    Identifier sinks;
};

/// Sources and sinks go to the first worker in each placement list.
/// Throws if the topology has no worker or an empty allow list.
[[nodiscard]] Placement choosePlacement(const ClusterConfiguration& topology);

/// The system under test of the test files with equal configuration overrides:
/// a coordinator with an in-memory catalog, and the workers registered with it.
/// Destroying the cluster shuts down the coordinator and with it the embedded workers.
/// A worker reads its configuration only when it starts, so test files with other overrides need another cluster.
class Cluster
{
public:
    struct Config
    {
        Bridge::WorkerMode mode = Bridge::WorkerMode::Embedded;

        ClusterConfiguration topology;

        QueryOptimizerConfiguration optimizerConfig;

        /// The command line sets these for every worker.
        Schema<LiteralConfigValue, Ordered> workerConfig;
    };

    /// Registers the workers of the topology at the coordinator, with the overrides of this cluster's test files.
    /// Throws if the coordinator does not start or rejects a worker.
    explicit Cluster(const Config& config, const ConfigurationOverride& overrides = {});

    [[nodiscard]] const Bridge::Coordinator& getCoordinator() const { return *coordinator; }

    /// False for a remote run, because its workers take no overrides.
    [[nodiscard]] bool runsInThisProcess() const { return mode == Bridge::WorkerMode::Embedded; }

private:
    rust::Box<Bridge::Coordinator> coordinator;
    Bridge::WorkerMode mode;
};

}
