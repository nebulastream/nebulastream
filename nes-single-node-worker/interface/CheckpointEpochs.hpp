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

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>

namespace NES
{

/// Asks the receiver channel `channel` to start the checkpoint of `epoch`. Only channels that use stateful checkpointing act on
/// it, and only if `epoch` is their current epoch and its checkpoint was not started yet, so rolls can be safely retried.
struct ChannelEpochRoll
{
    std::string channel;
    uint64_t epoch = 0;
};

struct CompletedCheckpointEpoch
{
    uint64_t epoch = 0;
    std::chrono::system_clock::time_point completedAt;
};

/// The highest checkpoint epoch the sender channel `channel` completed. Empty if the channel is unknown, has not completed an
/// epoch yet, or does not use stateful checkpointing.
struct ChannelCompletedEpoch
{
    std::string channel;
    std::optional<CompletedCheckpointEpoch> completed;
};

}
