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

#include <Serialization/LogicalOperatorReflection.hpp>

#include <cstdint>
#include <memory>
#include <utility>

#include <Operators/LogicalOperator.hpp>
#include <Util/Reflection.hpp>
#include <ErrorHandling.hpp>
#include <LogicalOperatorUnreflectionRegistry.hpp>

namespace NES
{

Unreflector<std::shared_ptr<const detail::ErasedLogicalOperator>>::Unreflector(ContextType state) : state(std::move(state))
{
}

std::shared_ptr<const detail::ErasedLogicalOperator>
Unreflector<std::shared_ptr<const detail::ErasedLogicalOperator>>::operator()(const Reflected& data, const ReflectionContext& context) const
{
    if (!state)
    {
        throw CannotDeserialize("Shared pointer deserialization state must not be null");
    }
    if (data.isEmpty())
    {
        return nullptr;
    }
    const auto id = context.unreflect<int64_t>(data);
    return state->resolve<detail::ErasedLogicalOperator>(
        id,
        [&context](const Reflected& definition)
        {
            auto [type, operatorId, traitSet, config] = context.unreflect<detail::ReflectedErasedLogicalOperator>(definition);
            auto createdOpt = LogicalOperatorUnreflectionRegistry::instance().unreflect(type, config, context);
            if (!createdOpt.has_value())
            {
                throw CannotDeserialize("Could not create operator of type {}", type);
            }
            auto created = std::move(createdOpt).value();
            created = created.withTraitSet(std::move(traitSet));
            created = created.withOperatorId(operatorId);
            return std::const_pointer_cast<detail::ErasedLogicalOperator>(std::move(created).self);
        });
}

Reflected Reflector<TypedLogicalOperator<detail::ErasedLogicalOperator>>::operator()(
    const TypedLogicalOperator<detail::ErasedLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(op.self);
}

TypedLogicalOperator<detail::ErasedLogicalOperator>
Unreflector<TypedLogicalOperator<detail::ErasedLogicalOperator>>::operator()(const Reflected& rfl, const ReflectionContext& context) const
{
    auto self = context.unreflect<std::shared_ptr<const detail::ErasedLogicalOperator>>(rfl);
    if (!self)
    {
        throw CannotDeserialize("Logical operator must not be null");
    }
    return TypedLogicalOperator<detail::ErasedLogicalOperator>{std::move(self)};
}

}
