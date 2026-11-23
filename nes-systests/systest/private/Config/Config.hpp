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

#include <cstdint>
#include <string>
#include <vector>
#include <Configurations/ConfigLiteral.hpp>
#include <Configurations/Util.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Calcite/QueryOptimizerConfiguration.hpp>
#include <WorkerConfig.hpp>

namespace NES
{

struct SystestClusterConfiguration
{
    std::vector<WorkerConfig> workers;
    std::vector<Host> allowSourcePlacement;
    std::vector<Host> allowSinkPlacement;
};

/// Note: for now we ignore/override the here specified default values with ones provided by argparse when parsing the command line
struct SystestConfiguration final
{
    /// Directory that a test name is relative to. Fixed at build time.
    std::string testDiscoverRoot = TEST_DISCOVER_DIR;
    /// Directories to lookup test files in. Default: the discovery root; replaced when directories are passed via -t/--testLocations.
    std::vector<std::string> testDiscoverDirs;
    /// Directory to lookup test data files in.
    std::string testDataDir = SYSTEST_EXTERNAL_DATA_DIR;
    /// Directory to lookup configuration files.
    std::string configDir = TEST_CONFIGURATION_DIR;
    /// Path to the log file.
    std::string logFilePath;
    /// Directly specified test files. If directly specified no lookup at the test discovery dir will happen.
    std::string directlySpecifiedTestFiles;
    /// Directly specified query numbers within the directly specified test files.
    std::vector<uint64_t> testQueryNumbers;
    /// File extension to find test files for.
    std::string testFileExtension = ".test";
    /// Directory with source and result files.
    std::string workingDir = PATH_TO_BINARY_DIR "/nes-systests/working-dir";
    /// Run queries in random order.
    bool randomQueryOrder = false;
    /// Number of maximal concurrently running queries.
    uint64_t numberConcurrentQueries = 6;
    /// Records the execution time of each query.
    bool benchmark = false;
    /// Plans each query but runs none: a test case passes if its queries plan, or fail to plan where it expects an error.
    bool planOnly = false;
    /// Test groups to run.
    std::vector<std::string> testGroups;
    /// Test groups to exclude.
    std::vector<std::string> excludeGroups;
    /// Test files to disable.
    std::vector<std::string> disabledTestFiles;
    /// Used query compiler config file (.yaml).
    std::string queryCompilerConfig;
    /// Use remote worker.
    bool remoteWorker = false;
    /// Cluster configuration.
    std::string clusterConfigPath = TEST_CONFIGURATION_DIR "/topologies/two-node.yaml";
    /// Run controls shared by the scheduler and CLI.
    uint64_t shuffleSeed = 0;
    uint64_t queryTimeoutSeconds = 300;
    /// Write the placed physical plan of each query to this directory (`<query id>.json`, a stored plan), e.g. to change a
    /// parameter of one operator and run it with a `PLAN 'file.json' INTO sink` statement. Empty: write none.
    std::string dumpPlansDir;
    uint64_t benchmarkRounds = 1;
    uint64_t endlessRounds = 0;
    uint64_t endlessSeconds = 0;
    /// Continuously issue queries to the worker.
    bool endlessMode = false;

    bool excludeGroupsConfiguredInDisableConfig = false;
    bool excludedGroupsProvidedOnCommandLine = false;
    std::vector<std::string> globalExcludedGroups;

    SystestClusterConfiguration clusterConfig;
    /// Worker/optimizer config literals from the `-w` file and the command line after `--`
    /// (empty = nothing passed). They stay literals so per-test-file configuration overrides can
    /// be layered on top before resolving against SingleNodeWorkerConfiguration's declared schema.
    Schema<LiteralConfigValue, Ordered> workerOptimizerConfigLiterals;
    /// Explicitly resolved defaults: tests construct SystestConfiguration without going through
    /// the starter (which overwrites this from the `--` section), and the config structs are not
    /// default-initialized to their defaults.
    /// Test files hold finite inputs (see validateWorkerOptimizerConfig).
    QueryOptimizerConfiguration queryOptimizerConfig = []
    {
        auto configuration = defaultConfiguration<QueryOptimizerConfiguration>();
        configuration.finiteInputs = true;
        return configuration;
    }();
};
}
