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
#include <Configurations/BaseConfiguration.hpp>
#include <Configurations/BaseOption.hpp>
#include <Configurations/Enums/EnumOption.hpp>
#include <Configurations/ScalarOption.hpp>
#include <QueryOptimizerNetworkConfiguration.hpp>
#include <RegionStrategy.hpp>

namespace NES
{

enum class StreamJoinStrategy : uint8_t
{
    NESTED_LOOP_JOIN,
    HASH_JOIN,
    OPTIMIZER_CHOOSES
};

class QueryOptimizerConfiguration : public BaseConfiguration
{
public:
    QueryOptimizerConfiguration() = default;
    QueryOptimizerConfiguration(const std::string& name, const std::string& description) : BaseConfiguration(name, description) { };

    EnumOption<StreamJoinStrategy> joinStrategy
        = {"join_strategy",
           StreamJoinStrategy::OPTIMIZER_CHOOSES,
           "Join Strategy"
           "[NESTED_LOOP_JOIN|HASH_JOIN|OPTIMIZER_CHOOSES]."};

    BoolOption enableFT = {"enable_ft", "true", "Enables fault tolerance mechanisms"};

    EnumOption<RegionStrategy> defaultFTStrategy
        = {"default_ft_strategy",
           RegionStrategy::ZERO_STATE_CHECKPOINTING,
           "Default region FT strategy [DEDUPLICATE_ONLY|BACKUP_ONLY|ZERO_STATE_CHECKPOINTING]."};

    BoolOption lastRegionBackupLogging
        = {"last_region_backup_logging",
           "true",
           "whether the last region (no downstream region) should do backup logging. Temp parameter while external sinks dont support the checkpointint protocol"};

    QueryOptimizerNetworkConfiguration network = {"network", "Network configuration overrides for query decomposition"};

private:
    std::vector<BaseOption*> getOptions() override { return {&joinStrategy, &enableFT, &defaultFTStrategy, &lastRegionBackupLogging, &network}; }
};

}
