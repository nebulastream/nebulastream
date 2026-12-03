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

#include <set>
#include <string_view>
#include <typeindex>
#include <vector>

#include <Operators/LogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Rule.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

/// A query applies a decoder to a logical or an inline source, but the decoder reads the bytes of each physical source.
/// After the source rules, this rule moves every decoder below the union over the physical sources and below their input formatters.
/// Example: for a logical source with two physical sources,
/// `Decoder(Union(Formatter(Source1), Formatter(Source2)))` becomes `Union(Formatter(Decoder(Source1)), Formatter(Decoder(Source2)))`.
class DecoderBindingRule
{
public:
    static PlanRuleRegistryReturnType create(PlanRuleRegistryArguments arguments);

    static constexpr std::string_view NAME = "DecoderBindingRule";

    [[nodiscard]] LogicalPlan apply(const LogicalPlan& queryPlan) const;
    [[nodiscard]] std::set<std::type_index> needs() const;
    [[nodiscard]] std::set<std::type_index> neededBy() const;
};

static_assert(RuleConcept<DecoderBindingRule, LogicalPlan>);
}
