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

#include <Operators/Sources/DecoderLogicalOperator.hpp>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <Codecs/DecoderDescriptor.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <Schema/Binder.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/PlanRenderer.hpp>
#include <Util/Reflection.hpp>
#include <fmt/format.h>
#include <ErrorHandling.hpp>

namespace NES
{

DecoderLogicalOperator::DecoderLogicalOperator(WeakLogicalOperator self, DecoderDescriptor descriptor)
    : ManagedByOperator(std::move(self)), descriptor(std::move(descriptor))
{
}

DecoderLogicalOperator::DecoderLogicalOperator(WeakLogicalOperator self, DecoderDescriptor descriptor, LogicalOperator child)
    : ManagedByOperator(std::move(self)), descriptor(std::move(descriptor)), child(std::move(child))
{
    inferLocalSchema();
}

TypedLogicalOperator<DecoderLogicalOperator> DecoderLogicalOperator::create(DecoderDescriptor descriptor, LogicalOperator child)
{
    return TypedLogicalOperator<DecoderLogicalOperator>{std::move(descriptor), std::move(child)};
}

const DecoderDescriptor& DecoderLogicalOperator::getDecoderDescriptor() const
{
    return descriptor;
}

std::string_view DecoderLogicalOperator::getName() const noexcept
{
    return NAME;
}

std::string DecoderLogicalOperator::explain(ExplainVerbosity verbosity, OperatorId id) const
{
    if (verbosity == ExplainVerbosity::Debug)
    {
        return fmt::format("DECODER(opId: {}, type: {}, traitSet: {})", id, descriptor.getType(), traitSet.explain(verbosity));
    }
    return fmt::format("DECODER({})", descriptor.getType());
}

bool DecoderLogicalOperator::operator==(const DecoderLogicalOperator& rhs) const
{
    return descriptor == rhs.descriptor && outputSchema == rhs.outputSchema && traitSet == rhs.traitSet;
}

void DecoderLogicalOperator::inferLocalSchema()
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    outputSchema = unbind(child->getOutputSchema());
}

DecoderLogicalOperator DecoderLogicalOperator::withInferredSchema() const
{
    PRECONDITION(child.has_value(), "Child not set when calling schema inference");
    auto copy = *this;
    copy.child = copy.child->withInferredSchema();
    copy.inferLocalSchema();
    return copy;
}

TraitSet DecoderLogicalOperator::getTraitSet() const
{
    return traitSet;
}

DecoderLogicalOperator DecoderLogicalOperator::withTraitSet(TraitSet traitSet) const
{
    auto copy = *this;
    copy.traitSet = std::move(traitSet);
    return copy;
}

DecoderLogicalOperator DecoderLogicalOperator::withChildrenUnsafe(std::vector<LogicalOperator> children) const
{
    PRECONDITION(children.size() == 1, "A decoder has exactly one child, got {}", children.size());
    auto copy = *this;
    copy.child = std::move(children.at(0));
    return copy;
}

DecoderLogicalOperator DecoderLogicalOperator::withChildren(std::vector<LogicalOperator> children) const
{
    auto copy = withChildrenUnsafe(std::move(children));
    copy.inferLocalSchema();
    return copy;
}

std::vector<LogicalOperator> DecoderLogicalOperator::getChildren() const
{
    if (child.has_value())
    {
        return {*child};
    }
    return {};
}

LogicalOperator DecoderLogicalOperator::getChild() const
{
    PRECONDITION(child.has_value(), "Child not set when trying to retrieve child");
    return *child;
}

Schema<Field, Unordered> DecoderLogicalOperator::getOutputSchema() const
{
    PRECONDITION(outputSchema.has_value(), "Accessed output schema before calling schema inference");
    return NES::bindToOperator(self.lock(), outputSchema.value());
}

std::optional<TypedLogicalOperator<SourceDescriptorLogicalOperator>> findUnformattedSource(const LogicalOperator& op)
{
    if (const auto decoder = op.tryGetAs<DecoderLogicalOperator>())
    {
        return decoder.value()->getChild().tryGetAs<SourceDescriptorLogicalOperator>();
    }
    return op.tryGetAs<SourceDescriptorLogicalOperator>();
}

Reflected Reflector<TypedLogicalOperator<DecoderLogicalOperator>>::operator()(
    const TypedLogicalOperator<DecoderLogicalOperator>& op, const ReflectionContext& context) const
{
    return context.reflect(detail::ReflectedDecoderLogicalOperator{.operatorId = op.getId(), .decoder = op->getDecoderDescriptor()});
}

Unreflector<TypedLogicalOperator<DecoderLogicalOperator>>::Unreflector(ContextType plan) : plan(std::move(plan))
{
}

TypedLogicalOperator<DecoderLogicalOperator>
Unreflector<TypedLogicalOperator<DecoderLogicalOperator>>::operator()(const Reflected& reflected, const ReflectionContext& context) const
{
    auto [id, decoder] = context.unreflect<detail::ReflectedDecoderLogicalOperator>(reflected);
    auto children = plan->getChildrenFor(id, context);
    if (children.size() != 1)
    {
        throw CannotDeserialize("DecoderLogicalOperator requires exactly one child, but got {}", children.size());
    }
    return DecoderLogicalOperator::create(std::move(decoder), children.at(0));
}

}

uint64_t std::hash<NES::DecoderLogicalOperator>::operator()(const NES::DecoderLogicalOperator& op) const noexcept
{
    return std::hash<NES::DecoderDescriptor>{}(op.descriptor);
}
