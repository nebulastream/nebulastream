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

#include <Rules/Semantic/DecoderBindingRule.hpp>

#include <ranges>
#include <set>
#include <typeindex>
#include <vector>

#include <Operators/LogicalOperator.hpp>
#include <Operators/Sources/DecoderLogicalOperator.hpp>
#include <Operators/Sources/InputFormatterLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Operators/UnionLogicalOperator.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/Barriers/SemanticAnalysisBarrier.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Rules/Semantic/AnonymousSourceBindingRule.hpp>
#include <Rules/Semantic/LogicalSourceExpansionRule.hpp>
#include <ErrorHandling.hpp>
#include <PlanRuleRegistry.hpp>

namespace NES
{

namespace
{
/// The input is what the source rules made from the decoder's source:
/// a union over physical sources, or one physical source, each below its input formatter.
/// Each physical source gets a decoder of its own, because each source thread decodes the bytes of its own source.
/// The decoder goes directly below the formatter, which parses the decoded bytes.
LogicalOperator decodeEachSource(const TypedLogicalOperator<DecoderLogicalOperator>& decoder, const LogicalOperator& input)
{
    if (input.tryGetAs<UnionLogicalOperator>())
    {
        return input.withChildrenUnsafe(
            input.getChildren()
            | std::views::transform([&decoder](const LogicalOperator& child) { return decodeEachSource(decoder, child); })
            | std::ranges::to<std::vector>());
    }
    if (const auto formatter = input.tryGetAs<InputFormatterLogicalOperator>())
    {
        return input.withChildrenUnsafe({DecoderLogicalOperator::create(decoder->getDecoderDescriptor(), formatter.value()->getChild())});
    }
    if (input.tryGetAs<SourceDescriptorLogicalOperator>())
    {
        throw QueryInvalid(
            "The decoder {} decodes bytes for an input formatter, but its source has the NATIVE format, whose buffers already hold tuples",
            decoder->getDecoderDescriptor().getType());
    }
    throw QueryInvalid(
        "The decoder {} reads the bytes of a source, so its input must be a source, but it is {}",
        decoder->getDecoderDescriptor().getType(),
        input.getName());
}
}

LogicalPlan DecoderBindingRule::apply(const LogicalPlan& queryPlan) const
{
    PlanVisitor<> visitor{
        [](const LogicalOperator& op, std::vector<LogicalOperator> children) -> PlanVisitor<>::UpResult
        {
            if (const auto decoder = op.tryGetAs<DecoderLogicalOperator>())
            {
                return decodeEachSource(decoder.value(), children.at(0));
            }
            return op.withChildrenUnsafe(std::move(children));
        }};
    return visitor.apply(queryPlan);
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> DecoderBindingRule::needs() const
{
    return {typeid(LogicalSourceExpansionRule), typeid(AnonymousSourceBindingRule)};
}

/// NOLINTNEXTLINE(readability-convert-member-functions-to-static)
std::set<std::type_index> DecoderBindingRule::neededBy() const
{
    return {typeid(SemanticAnalysisBarrier)};
}

/// NOLINTNEXTLINE(performance-unnecessary-value-param)
PlanRuleRegistryReturnType DecoderBindingRule::create(PlanRuleRegistryArguments)
{
    return DecoderBindingRule{};
}

}
