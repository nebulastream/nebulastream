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
};

std::vector<FaultTestCase> parseFaultConfigFile(std::string& path);

void parseConfigAndInitFaultContext(std::string failpointConfigs, FaultInjectionContext& context);

}
