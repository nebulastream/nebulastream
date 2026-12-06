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

#include <memory>
#include <string>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Reflection.hpp>
#include <Util/Reflection/SharedPointerDeserializationState.hpp>

namespace NES::detail
{
struct ReflectedErasedLogicalOperator
{
    std::string type;
    OperatorId operatorId = INVALID_OPERATOR_ID;
    TraitSet traitSet;
    Reflected config;
};
}

namespace NES
{

template <>
struct Reflector<detail::ErasedLogicalOperator>
{
    Reflected operator()(const detail::ErasedLogicalOperator& op, const ReflectionContext& context) const
    {
        return context.reflect(
            detail::ReflectedErasedLogicalOperator{
                .type = std::string{op.getName()},
                .operatorId = op.getOperatorId(),
                .traitSet = op.getTraitSet(),
                .config = op.reflect(context),
            });
    }
};

template <>
struct Unreflector<std::shared_ptr<const detail::ErasedLogicalOperator>>
{
    using ContextType = std::shared_ptr<SharedPointerDeserializationState>;

    explicit Unreflector(ContextType state);
    std::shared_ptr<const detail::ErasedLogicalOperator> operator()(const Reflected& data, const ReflectionContext& context) const;

private:
    ContextType state;
};

template <>
struct Reflector<TypedLogicalOperator<detail::ErasedLogicalOperator>>
{
    Reflected operator()(const TypedLogicalOperator<detail::ErasedLogicalOperator>& op, const ReflectionContext& context) const;
};

template <>
struct Unreflector<TypedLogicalOperator<detail::ErasedLogicalOperator>>
{
    TypedLogicalOperator<detail::ErasedLogicalOperator> operator()(const Reflected& rfl, const ReflectionContext& context) const;
};

static_assert(HasTwoParamReflector<LogicalOperator>);
static_assert(HasTwoParamUnreflector<LogicalOperator>);

}
