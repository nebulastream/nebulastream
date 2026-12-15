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
#include <Config/Topology.hpp>
#include <Configurations/ConfigLiteral.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <SystestPaths.hpp>

namespace NES
{

/// Note: for now we ignore/override the here specified default values with ones provided by argparse when parsing the command line
struct SystestConfiguration final
{
    /// Directory that a test name is relative to. Default: fixed at build time; --testRoot changes it.
    std::string testDiscoverRoot = SystestPaths::testDiscoverDir().string();
    /// Directories to lookup test files in. Default: the discovery root; replaced when directories are passed via -t/--testLocations.
    std::vector<std::string> testDiscoverDirs;
    /// Directory to lookup test data files in.
    std::string testDataDir = SystestPaths::externalDataDir().string();
    /// Directory to lookup configuration files.
    std::string configDir = SystestPaths::configurationDir().string();
    /// Path to the log file.
    std::string logFilePath;
    /// Directly specified test files. If directly specified no lookup at the test discovery dir will happen.
    std::string directlySpecifiedTestFiles;
    /// Directly specified query numbers within the directly specified test files.
    std::vector<uint64_t> testQueryNumbers;
    /// File extension to find test files for.
    std::string testFileExtension = ".test";
    /// Directory with source and result files.
    std::string workingDir = (SystestPaths::binaryDir() / "nes-systests/working-dir").string();
    /// Run queries in random order.
    bool randomQueryOrder = false;
    /// Number of maximal concurrently running queries.
    uint64_t numberConcurrentQueries = 6;
    /// Records the execution time of each query.
    bool benchmark = false;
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
    std::string clusterConfigPath = (SystestPaths::configurationDir() / "topologies/two-node.yaml").string();
    /// Run controls shared by the scheduler and CLI.
    uint64_t shuffleSeed = 0;
    uint64_t queryTimeoutSeconds = 300;
    uint64_t benchmarkRounds = 1;
    uint64_t endlessRounds = 0;
    uint64_t endlessSeconds = 0;
    /// Continuously issue queries to the worker.
    bool endlessMode = false;

    bool excludeGroupsConfiguredInDisableConfig = false;
    bool excludedGroupsProvidedOnCommandLine = false;
    std::vector<std::string> globalExcludedGroups;

    ClusterConfiguration clusterConfig;
    /// Worker/optimizer config literals from the `-w` file and the command line after `--`
    /// (empty = nothing passed). They stay literals so per-test-file configuration overrides can
    /// be layered on top before resolving against SingleNodeWorkerConfiguration's declared schema.
    Schema<LiteralConfigValue, Ordered> workerOptimizerConfigLiterals;
};
}
