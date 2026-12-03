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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalJoin.hpp>

#include <string>
#include <utility>

#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Traits/JoinImplementationTypeTrait.hpp>
#include <Traits/Trait.hpp>
#include <Traits/TraitSet.hpp>
#include <ErrorHandling.hpp>
#include <LoweringRuleRegistry.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalJoin::apply(LogicalOperator logicalOperator)
{
    const auto traitSet = logicalOperator.getTraitSet();
    const auto implementationTraitOpt = getTrait<JoinImplementationTypeTrait>(traitSet);
    PRECONDITION(implementationTraitOpt.has_value(), "Join operator must have an implementation type trait");

    std::string targetRuleKey;
    switch (implementationTraitOpt.value()->implementationType)
    {
        case JoinImplementation::HASH_JOIN:
            targetRuleKey = "HashJoin";
            break;
        case JoinImplementation::NESTED_LOOP_JOIN:
            targetRuleKey = "NLJoin";
            break;
        case JoinImplementation::CHOICELESS:
            throw UnknownOptimizerRule("ImplementationTrait cannot be choiceless for join", logicalOperator.getName());
    }

    if (const auto rule = LoweringRuleRegistry::instance().find(targetRuleKey))
    {
        return (*rule)(LoweringRuleRegistryArguments{conf})->apply(std::move(logicalOperator));
    }
    throw UnknownOptimizerRule("Lowering rule '{}' for logical operator '{}' can't be resolved", targetRuleKey, logicalOperator.getName());
}

}
