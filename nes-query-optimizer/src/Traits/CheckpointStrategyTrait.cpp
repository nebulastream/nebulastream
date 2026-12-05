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

#include <Traits/CheckpointStrategyTrait.hpp>

#include <cstddef>
#include <string>
#include <string_view>
#include <typeinfo>
#include <Util/CheckpointStrategy.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <magic_enum/magic_enum.hpp>

namespace NES
{

CheckpointStrategyTrait::CheckpointStrategyTrait(const CheckpointStrategy strategy) : strategy(strategy)
{
}

const std::type_info& CheckpointStrategyTrait::getType() const /// NOLINT(readability-convert-member-functions-to-static)
{
    return typeid(CheckpointStrategyTrait);
}

size_t CheckpointStrategyTrait::hash() const
{
    return magic_enum::enum_integer(strategy);
}

std::string CheckpointStrategyTrait::explain(ExplainVerbosity) const
{
    return fmt::format("CheckpointStrategyTrait: {}", magic_enum::enum_name(strategy));
}

std::string_view CheckpointStrategyTrait::getName() const /// NOLINT(readability-convert-member-functions-to-static)
{
    return NAME;
}

Reflected Reflector<CheckpointStrategyTrait>::operator()(const CheckpointStrategyTrait& trait, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedCheckpointStrategyTrait{trait.strategy});
}

CheckpointStrategyTrait
Unreflector<CheckpointStrategyTrait>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [strategy] = context.unreflect<detail::ReflectedCheckpointStrategyTrait>(reflected);
    return CheckpointStrategyTrait{strategy};
}

}
