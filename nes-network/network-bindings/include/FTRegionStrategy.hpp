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
#include <nes-network-bindings/lib.h>
#include <RegionStrategy.hpp>

namespace NES
{

inline FTRegionStrategy toFTRegionStrategy(const RegionStrategy strategy)
{
    switch (strategy)
    {
        case RegionStrategy::DEDUPLICATE_ONLY:
            return FTRegionStrategy::DeduplicateOnly;
        case RegionStrategy::BACKUP_ONLY:
            return FTRegionStrategy::BackupOnly;
        case RegionStrategy::ZERO_STATE_CHECKPOINTING:
            return FTRegionStrategy::ZeroStateCheckpointing;
        case RegionStrategy::STATEFUL_CHECKPOINTING:
            return FTRegionStrategy::StatefulCheckpointing;
    }
    throw std::runtime_error("unknown ft region strategy");
}

}
