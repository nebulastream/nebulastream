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

#include <Sinks/HandoffSinkConfig.hpp>

#include <memory>
#include <Async/HandoffChannel.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>

namespace NES
{
namespace detail
{
struct ReflectedHandoffSinkConfig
{
    Reflected channel;
};
}

Reflected Reflector<HandoffSinkConfig>::operator()(const HandoffSinkConfig& config, const ReflectionContext& context) const
{
    INVARIANT(config.channel != nullptr, "HandoffSinkConfig requires a non-null channel");
    return context.reflect(detail::ReflectedHandoffSinkConfig{.channel = context.reflect(*config.channel)});
}

HandoffSinkConfig Unreflector<HandoffSinkConfig>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    const auto wire = context.unreflect<detail::ReflectedHandoffSinkConfig>(data);
    return HandoffSinkConfig{std::make_shared<HandoffChannel>(context.unreflect<HandoffChannel>(wire.channel))};
}
}
