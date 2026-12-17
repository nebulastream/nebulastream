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

#include <Runner/Cluster.hpp>

#include <algorithm>
#include <iterator>
#include <memory>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <nes-coordinator-bridge/coordinator.h>
#include <rust/cxx.h>

#include <Config/Topology.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/ConfigParsing.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Model/ConfigurationOverride.hpp>
#include <Rewriter/Constants.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <BridgeConfig.hpp>
#include <ErrorHandling.hpp>
#include <PlannerBridge.hpp>

namespace NES
{

namespace
{

rust::Box<Bridge::Coordinator> startCoordinator(const Cluster::Config& config)
{
    try
    {
        return Bridge::start_coordinator(
            Bridge::CatalogBackend::Memory,
            config.mode,
            std::make_unique<Bridge::PlannerBridge>(config.optimizerConfig, config.mode),
            /// The explain check compares the lines of a printed plan with the expected lines of a test.
            /// JSON would return the plan as one string with escaped line breaks, so the comparison would fail.
            Bridge::OutputFormat::Text);
    }
    catch (const rust::Error& error)
    {
        throw TestException("could not start the coordinator: {}", error.what());
    }
}

std::string createWorkerStatement(const TopologyWorker& worker)
{
    const auto name = Identifier::tryParse(std::string{worker.name.view()});
    if (not name or name->asCanonicalString().contains('"'))
    {
        throw TestException("invalid worker name '{}'", worker.name);
    }
    std::vector options{fmt::format("{} AS DATA", Sql::stringLiteral(worker.dataAddress))};
    if (worker.host)
    {
        options.push_back(fmt::format("{} AS HOST", Sql::stringLiteral(*worker.host)));
    }
    if (worker.maxOperators.has_value())
    {
        options.push_back(fmt::format("{} AS MAX_OPERATORS", *worker.maxOperators));
    }
    for (const auto& downstream : worker.downstream)
    {
        options.push_back(fmt::format("{} AS DOWNSTREAM", Sql::stringLiteral(downstream.view())));
    }
    std::ranges::transform(worker.config, std::back_inserter(options), Bridge::literalToSql);
    return fmt::format(R"(CREATE WORKER "{}" {})", name->asCanonicalString(), Sql::setClause(Sql::optionList(options)));
}

}

Placement choosePlacement(const ClusterConfiguration& topology)
{
    if (topology.workers.empty() or topology.allowSourcePlacement.empty() or topology.allowSinkPlacement.empty())
    {
        throw TestException("the topology needs at least one worker, and one host each that allows sources and sinks");
    }
    /// The first allowed host, not one chosen to spread the work.
    /// The lists permit a placement and do not check that data can reach it:
    /// `two-nodes-localhost.yaml` allows a sink on either node while only one is downstream of the source.
    return Placement{.sources = topology.allowSourcePlacement.front(), .sinks = topology.allowSinkPlacement.front()};
}

/// An embedded worker starts with the settings of the topology, the command line and the test files, in rising precedence.
/// A remote worker is already running, so the cluster registers it without settings.
Cluster::Cluster(const Config& config, const ConfigurationOverride& overrides) : coordinator{startCoordinator(config)}, mode{config.mode}
{
    const auto embedded = mode == Bridge::WorkerMode::Embedded;
    std::vector<std::string> testFileArguments;
    for (const auto& [key, value] : overrides)
    {
        testFileArguments.push_back(fmt::format("--{}={}", key, value));
    }
    const auto testFileConfig = embedded ? parseCommandLineConfig(testFileArguments) : Schema<LiteralConfigValue, Ordered>{};
    for (const auto& worker : config.topology.workers)
    {
        auto configured = worker;
        if (embedded)
        {
            configured.host.reset();
        }
        configured.config = embedded ? mergeConfigLayers({{.name = "topology", .literals = worker.config},
                                                          {.name = "run configuration", .literals = config.workerConfig},
                                                          {.name = "test file", .literals = testFileConfig}})
                                           .literals
                                     : Schema<LiteralConfigValue, Ordered>{};
        if (const auto registered = coordinator->submit(createWorkerStatement(configured), Bridge::WaitMode::None, 0);
            not registered.errors.empty())
        {
            throw Exception{std::string{registered.errors.front().msg}, registered.errors.front().code};
        }
    }
}

}
