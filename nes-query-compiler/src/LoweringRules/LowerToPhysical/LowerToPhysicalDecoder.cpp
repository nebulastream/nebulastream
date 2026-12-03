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

#include <LoweringRules/LowerToPhysical/LowerToPhysicalDecoder.hpp>

#include <memory>

#include <LoweringRules/AbstractLoweringRule.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/DecoderLogicalOperator.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Util/SchemaFactory.hpp>
#include <DecoderPhysicalOperator.hpp>
#include <PhysicalOperator.hpp>

namespace NES
{

LoweringRuleResultSubgraph LowerToPhysicalDecoder::apply(LogicalOperator logicalOperator)
{
    const auto decoder = logicalOperator.getAs<DecoderLogicalOperator>();
    const auto traitSet = logicalOperator.getTraitSet();
    const auto memoryLayoutType = traitSet.get<MemoryLayoutTypeTrait>()->memoryLayout;

    const auto wrapper = std::make_shared<PhysicalOperatorWrapper>(
        DecoderPhysicalOperator(decoder->getDecoderDescriptor()),
        createPhysicalOutputSchema(decoder->getChild().getTraitSet()),
        createPhysicalOutputSchema(traitSet),
        memoryLayoutType,
        memoryLayoutType);
    return {.root = wrapper, .leaves = {wrapper}};
}

}
