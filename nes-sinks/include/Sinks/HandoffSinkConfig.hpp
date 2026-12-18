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

#include <expected>
#include <memory>
#include <utility>
#include <Async/HandoffChannel.hpp>
#include <Util/ReflectionFwd.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
class InstantiatedConfig;

/// Planner-created configuration sharing its channel with the paired AsyncSourceConfig.
struct HandoffSinkConfig
{
    explicit HandoffSinkConfig(std::shared_ptr<HandoffChannel> channel) : channel(std::move(channel))
    {
        PRECONDITION(this->channel != nullptr, "HandoffSinkConfig requires a non-null channel");
    }

    std::shared_ptr<HandoffChannel> channel;

    static std::expected<HandoffSinkConfig, Exception> fromConfig(const InstantiatedConfig& config);
};

template <>
struct Reflector<HandoffSinkConfig>
{
    Reflected operator()(const HandoffSinkConfig& config, const ReflectionContext& context) const;
};

template <>
struct Unreflector<HandoffSinkConfig>
{
    HandoffSinkConfig operator()(const Reflected& data, const ReflectionContext& context) const;
};
}
