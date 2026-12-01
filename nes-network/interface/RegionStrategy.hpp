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

#include <stdexcept>
#include <string>

namespace NES
{

enum class RegionStrategy
{
    DEDUPLICATE_ONLY,
    BACKUP_ONLY,
    ZERO_STATE_CHECKPOINTING,
    STATEFUL_CHECKPOINTING,
};

inline std::string toString(const RegionStrategy strategy)
{
    switch (strategy)
    {
        case RegionStrategy::DEDUPLICATE_ONLY:
            return "DEDUPLICATE_ONLY";
        case RegionStrategy::BACKUP_ONLY:
            return "BACKUP_ONLY";
        case RegionStrategy::ZERO_STATE_CHECKPOINTING:
            return "ZERO_STATE_CHECKPOINTING";
        case RegionStrategy::STATEFUL_CHECKPOINTING:
            return "STATEFUL_CHECKPOINTING";
    }
}

inline RegionStrategy fromString(const std::string& name)
{
    if (name == "DEDUPLICATE_ONLY")
    {
        return RegionStrategy::DEDUPLICATE_ONLY;
    }
    if (name == "BACKUP_ONLY")
    {
        return RegionStrategy::BACKUP_ONLY;
    }
    if (name == "ZERO_STATE_CHECKPOINTING")
    {
        return RegionStrategy::ZERO_STATE_CHECKPOINTING;
    }
    if (name == "STATEFUL_CHECKPOINTING")
    {
        return RegionStrategy::STATEFUL_CHECKPOINTING;
    }
    throw std::runtime_error("unknown ft region strategy");
}

}