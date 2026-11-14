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

#include <string>
#include <unordered_map>
#include <vector>
#include <FaultSimulator.hpp>

namespace NES
{

enum FaultConfigMode
{
    SYSTESTS,
    CLI,
};

class FaultTestCase
{
public:
    FaultConfigMode mode = FaultConfigMode::SYSTESTS;
    std::vector<std::string> systestFiles;
    std::string globalConfig;
    std::string topologyConfig;
    /// Optional `optimizer:` overrides from the testcase, forwarded to the systest binary as
    /// `--optimizer key=value` (e.g. "network.defer_input_formatter" -> "true"). The cluster_config
    /// topology YAML itself has no "optimizer:" key of its own (unlike the nes-cli's unified YAML),
    /// so this is the only way for a SYSTESTS-mode fault-testing config to set these.
    std::vector<std::pair<std::string, std::string>> optimizerOverrides;
};

std::vector<FaultTestCase> parseFaultConfigFile(std::string& path);

void parseConfigAndInitFaultContext(std::string failpointConfigs, FaultInjectionContext& context);

}
