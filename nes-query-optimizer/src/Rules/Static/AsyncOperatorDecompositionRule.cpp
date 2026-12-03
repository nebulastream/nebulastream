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
#include <Rules/Static/AsyncOperatorDecompositionRule.hpp>

#include <algorithm>
#include <any>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <ranges>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <variant>
#include <vector>
#include <Async/HandoffChannel.hpp>
#include <DataTypes/DataType.hpp>
#include <DataTypes/UnboundField.hpp>
#include <Functions/ConstantValueLogicalFunction.hpp>
#include <Functions/FieldAccessLogicalFunction.hpp>
#include <Functions/LogicalFunction.hpp>
#include <Identifiers/Identifier.hpp>
#include <Identifiers/Identifiers.hpp>
#include <Identifiers/NESStrongType.hpp>
#include <Identifiers/QualifiedIdentifier.hpp>
#include <Interface/BufferRef/LowerSchemaProvider.hpp>
#include <Operators/AsyncLoweringContext.hpp>
#include <Operators/AsynchronousOperator.hpp>
#include <Operators/LogicalOperator.hpp>
#include <Operators/LogicalOperatorFwd.hpp>
#include <Operators/ProjectionLogicalOperator.hpp>
#include <Operators/Sinks/SinkLogicalOperator.hpp>
#include <Operators/Sources/SourceDescriptorLogicalOperator.hpp>
#include <OutputFormatters/OutputFormatterDescriptor.hpp>
#include <Plans/LogicalPlan.hpp>
#include <Rules/PlanVisitor.hpp>
#include <Rules/Static/DecideFieldMappings.hpp>
#include <Schema/Field.hpp>
#include <Schema/Schema.hpp>
#include <Schema/SchemaFwd.hpp>
#include <Sinks/HandoffSinkConfig.hpp>
#include <Sinks/SinkCatalog.hpp>
#include <Sources/AsyncCallGraph.hpp>
#include <Sources/AsyncInputAccessor.hpp>
#include <Sources/AsyncSourceConfig.hpp>
#include <Sources/SourceCatalog.hpp>
#include <Sources/SourceDescriptor.hpp>
#include <Traits/FieldMappingTrait.hpp>
#include <Traits/FieldOrderingTrait.hpp>
#include <Traits/MemoryLayoutTypeTrait.hpp>
#include <Traits/PlacementTrait.hpp>
#include <Traits/Trait.hpp>
#include <Traits/TraitSet.hpp>
#include <Util/Any.hpp>
#include <AsyncOperatorLoweringRegistry.hpp>
#include <ErrorHandling.hpp>
#include <InputFormatterDescriptor.hpp>

namespace NES
{
namespace
{
struct AsyncRegion
{
    Host onNode;
    MemoryLayoutType memoryLayout;
    bool operator==(const AsyncRegion&) const = default;
};

using FragmentId = NESStrongType<uint64_t, struct FragmentIdTag, 0, 1>;
constexpr FragmentId MULTIPLE_FRAGMENTS = INVALID<FragmentId>;

struct DownContext
{
    FragmentId fragmentId = MULTIPLE_FRAGMENTS;
    std::optional<AsyncRegion> parentRegion;
};

struct OperatorContext
{
    std::optional<AsyncRegion> region;
    bool mergeIntoParent = false;
};

struct PendingAsyncRegion
{
    LogicalOperator input;
    std::vector<LogicalOperator> bottomUpOps;
};

/// The map is scoped to the projection's child schema, never to globally reused result names.
template <typename Value>
std::unordered_map<QualifiedIdentifierBase<1>, Value>
projectFields(const ProjectionLogicalOperator& projection, const std::unordered_map<QualifiedIdentifierBase<1>, Value>& input)
{
    auto result = projection.hasAsterisk() ? input : std::unordered_map<QualifiedIdentifierBase<1>, Value>{};
    for (const auto& [output, expression] : projection.getProjections())
    {
        const auto& source = expression.template getAs<FieldAccessLogicalFunction>()->getField().getFullyQualifiedName();
        result.insert_or_assign(output.getFullyQualifiedName(), input.at(source));
    }
    return result;
}

Field inputField(const LogicalOperator& op, const QualifiedIdentifierBase<1>& name)
{
    const auto field = op.getOutputSchema().getFieldByName(name);
    if (!field)
    {
        throw CannotInferSchema("Async region input field {} is absent", name);
    }
    return *field;
}

LogicalOperator
withSchemaTraits(const LogicalOperator& op, const LogicalOperator& original, const Schema<UnqualifiedUnboundField, Ordered>& schema)
{
    auto traits = TraitSet{
        original.getTraitSet()
        | std::views::filter(
            [](const Trait& trait)
            { return trait.getTypeInfo() != typeid(FieldMappingTrait) && trait.getTypeInfo() != typeid(FieldOrderingTrait); })};
    traits.insert(FieldOrderingTrait{schema});
    return DecideFieldMappings::withInferredFieldMapping(op.withTraitSet(std::move(traits)));
}
}

LogicalOperator AsyncOperatorDecompositionRule::splitRegion(
    const std::vector<LogicalOperator>& bottomUpRegion, LogicalOperator input, std::vector<LogicalOperator>& roots) const
{
    PRECONDITION(!bottomUpRegion.empty(), "Async region must contain at least one operator");
    const auto& top = bottomUpRegion.back();
    const auto node = top.getTraitSet().get<PlacementTrait>()->onNode;
    if (top.getTraitSet().get<MemoryLayoutTypeTrait>()->memoryLayout != MemoryLayoutType::ROW_LAYOUT)
    {
        throw NotImplemented("Async operators currently require row layout");
    }
    const auto inputOrder = input.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();
    const auto outputOrder = top.getTraitSet().get<FieldOrderingTrait>()->getOrderedFields();

    /// First determine escaping field provenance without constructing any native implementation.
    /// Maps each field to its surviving entry-field name, or std::nullopt if produced inside the region.
    /// This lets input slots be renamed before a result reuses their logical names or changes their types.
    std::unordered_map<QualifiedIdentifierBase<1>, std::optional<QualifiedIdentifierBase<1>>> origins;
    for (const auto& field : input.getOutputSchema())
    {
        origins.emplace(field.getFullyQualifiedName(), field.getFullyQualifiedName());
    }
    for (const auto& op : bottomUpRegion)
    {
        if (const auto projection = op.tryGetAs<ProjectionLogicalOperator>())
        {
            origins = projectFields(*projection.value(), origins);
        }
        else
        {
            const auto childSchema = op.getChildren().front().getOutputSchema();
            for (const auto& field : op.getOutputSchema())
            {
                if (!childSchema.contains(field.getFullyQualifiedName()))
                {
                    origins.emplace(field.getFullyQualifiedName(), std::nullopt);
                }
            }
        }
    }

    std::unordered_set<QualifiedIdentifierBase<1>> reserved;
    for (const auto& field : inputOrder)
    {
        reserved.insert(field.getFullyQualifiedName());
    }
    for (const auto& field : outputOrder)
    {
        reserved.insert(field.getFullyQualifiedName());
    }
    std::unordered_map<QualifiedIdentifierBase<1>, QualifiedIdentifierBase<1>> physicalInputs;
    std::vector<ProjectionLogicalOperator::UnboundProjection> snapshots;
    std::vector<UnqualifiedUnboundField> snapshotFields;
    size_t nextInput = 0;
    bool renamed = false;
    for (const auto& field : inputOrder)
    {
        const auto& name = field.getFullyQualifiedName();
        auto physical = name;
        if (const auto found = origins.find(name); found != origins.end())
        {
            const auto& forwarded = found->second;
            if (!forwarded || *forwarded != name)
            {
                physical = QualifiedIdentifier::create(Identifier::parse("__async_input_" + std::to_string(nextInput++)));
                while (!reserved.insert(physical).second)
                {
                    physical = QualifiedIdentifier::create(Identifier::parse("__async_input_" + std::to_string(nextInput++)));
                }
                renamed = true;
            }
        }
        physicalInputs.emplace(name, physical);
        snapshots.emplace_back(physical, FieldAccessLogicalFunction{inputField(input, name)});
        snapshotFields.emplace_back(physical, field.getDataType());
    }
    const auto inputMapping = input.getTraitSet().get<FieldMappingTrait>();
    const bool hasPhysicalAliases = std::ranges::any_of(
        input.getOutputSchema(),
        [&](const Field& field)
        {
            const auto physical = inputMapping->getMapping(field.unbound());
            return !physical || *physical != field.getFullyQualifiedName();
        });
    if (renamed || hasPhysicalAliases)
    {
        input = withSchemaTraits(
            ProjectionLogicalOperator::create(input, std::move(snapshots), ProjectionLogicalOperator::Asterisk{false}),
            top,
            Schema<UnqualifiedUnboundField, Ordered>{snapshotFields});
    }

    /// The paired endpoints have exactly the same physical schema. Internal producer values have no tuple slots.
    std::vector<UnqualifiedUnboundField> physicalFields{outputOrder.begin(), outputOrder.end()};
    std::unordered_set<QualifiedIdentifierBase<1>> physicalNames;
    for (const auto& field : physicalFields)
    {
        physicalNames.insert(field.getFullyQualifiedName());
    }
    for (const auto& field : snapshotFields)
    {
        if (physicalNames.insert(field.getFullyQualifiedName()).second)
        {
            physicalFields.push_back(field);
        }
    }
    const Schema<UnqualifiedUnboundField, Ordered> physicalSchema{physicalFields};
    AsyncCallGraphBuilder builder{physicalSchema};
    std::unordered_map<QualifiedIdentifierBase<1>, AsyncInputAccessor> fields;
    for (const auto& [logical, physical] : physicalInputs)
    {
        fields.emplace(logical, AsyncInputAccessor{builder.input(physical)});
    }
    for (const auto& op : bottomUpRegion)
    {
        if (const auto projection = op.tryGetAs<ProjectionLogicalOperator>())
        {
            fields = projectFields(*projection.value(), fields);
            continue;
        }
        AsyncLoweringContext context{fields};
        auto implementation = lowerAsyncOperator(op, context);
        const auto declared = implementation.getWrittenFields();
        const auto producer = builder.call(std::move(implementation), context.getDependencies());
        /// An operator invocation is an effect root even when no result leaves this region.
        builder.require(producer);
        const auto childSchema = op.getChildren().front().getOutputSchema();
        /// Written fields are not the full row schema. For now every write must append a new
        /// field; supporting replacement later also requires tracking overwritten field provenance.
        if (op.getOutputSchema().size() != childSchema.size() + declared.size())
        {
            throw CannotInferSchema("Async operators currently must append their written fields to the input schema");
        }
        for (const auto& inputField : childSchema)
        {
            const auto forwarded = op.getOutputSchema().getFieldByName(inputField.getFullyQualifiedName());
            if (!forwarded || forwarded->getDataType() != inputField.getDataType())
            {
                throw CannotInferSchema("Async operators currently must preserve all input fields unchanged");
            }
        }
        size_t index = 0;
        for (const auto& result : declared)
        {
            if (childSchema.contains(result.getFullyQualifiedName()))
            {
                throw CannotInferSchema("Async operators currently cannot overwrite input field {}", result.getFullyQualifiedName());
            }
            const auto logical = op.getOutputSchema().getFieldByName(result.getFullyQualifiedName());
            if (!logical || logical->getDataType() != result.getDataType())
            {
                throw CannotInferSchema("Async lowering must preserve its declared result names and types");
            }
            fields.emplace(result.getFullyQualifiedName(), AsyncInputAccessor{producer->output(index++)});
        }
    }
    std::vector<ProjectionLogicalOperator::UnboundProjection> padding;
    for (const auto& field : physicalSchema)
    {
        const auto& name = field.getFullyQualifiedName();
        const auto final = origins.find(name);
        if (final != origins.end())
        {
            if (const auto& source = final->second; source)
            {
                if (physicalInputs.at(*source) != name)
                {
                    padding.emplace_back(name, FieldAccessLogicalFunction{inputField(input, physicalInputs.at(*source))});
                }
            }
            else
            {
                auto placeholder = [&field]() -> LogicalFunction
                {
                    const auto& type = field.getDataType();
                    std::string literal = "0";
                    if (type.isType(DataType::Type::VARSIZED))
                    {
                        literal.clear();
                    }
                    else if (type.isType(DataType::Type::BOOLEAN))
                    {
                        literal = "false";
                    }
                    else if (type.isType(DataType::Type::CHAR))
                    {
                        literal.assign(1, '\0');
                    }
                    return ConstantValueLogicalFunction{type, std::move(literal)};
                }();
                padding.emplace_back(name, std::move(placeholder));
                const auto& accessor = fields.at(name);
                builder.exportOutput(std::get<AsyncResultReference>(accessor.getSource()), name);
            }
        }
    }
    /// Preserve unchanged inputs through the normal asterisk path, rather than generating one
    /// physical map per forwarded field at every async boundary. A projection with no explicit
    /// expressions would have no physical root after a non-source child, so retain an ordinary
    /// materialization when all results are internal or discarded.
    const bool forwardInputs = !padding.empty();
    if (!forwardInputs)
    {
        for (const auto& field : physicalSchema)
        {
            const auto& name = field.getFullyQualifiedName();
            padding.emplace_back(name, FieldAccessLogicalFunction{inputField(input, name)});
        }
    }
    const auto padded = withSchemaTraits(
        ProjectionLogicalOperator::create(input, std::move(padding), ProjectionLogicalOperator::Asterisk{forwardInputs}),
        top,
        physicalSchema);
    const auto channel = std::make_shared<HandoffChannel>(configuration.channelCapacity.value_or(HandoffChannel::DEFAULT_CAPACITY));
    AsyncSourceConfig sourceConfig{.channel = channel, .calls = builder.build()};
    if (configuration.maxConcurrency)
    {
        sourceConfig.maxConcurrency = *configuration.maxConcurrency;
    }
    const auto sinkDescriptor = sinkCatalog->createAnonymousSinkDescriptor(
        std::make_shared<const Schema<UnqualifiedUnboundField, Ordered>>(physicalSchema),
        GeneralSinkConfig{.host = Host(node.getRawValue())},
        PluginSinkConfiguration{Identifier::parse("Handoff"), ExplicitAny{std::any{HandoffSinkConfig{.channel = channel}}}},
        OutputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}});
    roots.emplace_back(SinkLogicalOperator::create(padded, sinkDescriptor)->withTraitSet(top.getTraitSet()));
    const auto descriptor = sourceCatalog->getAnonymousSource(
        PhysicalSourceBuilder{
            GeneralSourceConfig{.host = Host(node.getRawValue()), .maxInflightBuffers = std::nullopt},
            PluginSourceConfiguration{Identifier::parse("Async"), ExplicitAny{std::any{std::move(sourceConfig)}}},
            InputFormatterDescriptor{Identifier::parse("NATIVE"), ExplicitAny{std::any{std::monostate{}}}}},
        physicalSchema);
    INVARIANT(descriptor.has_value(), "Failed to add physical source for async region");
    auto source = withSchemaTraits(SourceDescriptorLogicalOperator::create(*descriptor), top, physicalSchema);
    if (physicalSchema == outputOrder)
    {
        return source;
    }
    std::vector<ProjectionLogicalOperator::UnboundProjection> restored;
    for (const auto& field : outputOrder)
    {
        const auto& name = field.getFullyQualifiedName();
        restored.emplace_back(name, FieldAccessLogicalFunction{source.getOutputSchema().getFieldByName(name).value()});
    }
    return withSchemaTraits(
        ProjectionLogicalOperator::create(source, std::move(restored), ProjectionLogicalOperator::Asterisk{false}), top, outputOrder);
}

LogicalPlan AsyncOperatorDecompositionRule::apply(LogicalPlan plan) const
{
    using DecompositionVisitor = PlanVisitor<OperatorContext, DownContext, std::optional<PendingAsyncRegion>>;
    std::unordered_set<LogicalOperator> seenRoots;
    std::unordered_set<LogicalOperator> duplicateRoots;
    for (const auto& root : plan.getRootOperators())
    {
        if (!seenRoots.insert(root).second)
        {
            duplicateRoots.insert(root);
        }
    }

    FragmentId::Underlying nextFragmentId = FragmentId::INITIAL;
    const auto allocateFragmentId = [&nextFragmentId]() { return FragmentId{nextFragmentId++}; };
    std::vector<LogicalOperator> roots;
    DecompositionVisitor visitor{
        DecompositionVisitor::FunctionDown{
            [&allocateFragmentId,
             &duplicateRoots](const LogicalOperator& op, const std::vector<DownContext>& parentContexts) -> DecompositionVisitor::DownResult
            {
                /// Find out whether current operator is part of multiple fragments and if not, propagate the fragment id
                const FragmentId candidateFragmentId = parentContexts.empty() ? allocateFragmentId() : parentContexts.front().fragmentId;
                const bool spansMultipleFragments = duplicateRoots.contains(op) || candidateFragmentId == MULTIPLE_FRAGMENTS
                    || std::ranges::any_of(parentContexts,
                                           [candidateFragmentId](const DownContext& ctx) { return ctx.fragmentId != candidateFragmentId; });
                const bool isAsyncOp = op.tryGetAs<AsynchronousOperator>().has_value();
                if (spansMultipleFragments && isAsyncOp)
                {
                    throw UnsupportedQuery(
                        "Shared async subplans cannot span multiple sinks, worker fragments, or downstream async stages");
                }
                const FragmentId currentFragmentId = spansMultipleFragments ? MULTIPLE_FRAGMENTS : candidateFragmentId;

                const auto children = op.getChildren();
                const auto opPlacement = op.getTraitSet().tryGet<PlacementTrait>();
                const auto region = [&]() -> std::optional<AsyncRegion>
                {
                    if (children.size() != 1)
                    {
                        return std::nullopt;
                    }
                    if (!isAsyncOp)
                    {
                        const auto projection = op.tryGetAs<ProjectionLogicalOperator>();
                        if (!projection
                            || !std::ranges::all_of(
                                projection.value()->getProjections(),
                                [](const auto& entry) { return entry.second.template tryGetAs<FieldAccessLogicalFunction>().has_value(); }))
                        {
                            return std::nullopt;
                        }
                    }
                    const auto opLayout = op.getTraitSet().tryGet<MemoryLayoutTypeTrait>();
                    PRECONDITION(opPlacement && opLayout, "Async region candidate must have placement and memory layout traits");
                    return AsyncRegion{.onNode = opPlacement.value()->onNode, .memoryLayout = opLayout.value()->memoryLayout};
                }();
                const bool mergeIntoParent
                    = region.has_value() && parentContexts.size() == 1 && parentContexts.front().parentRegion == region;
                std::unordered_map<LogicalOperator, size_t> childOccurrences;
                for (const auto& child : children)
                {
                    ++childOccurrences[child];
                }

                std::unordered_map<LogicalOperator, DownContext> childContexts;
                for (const auto& child : children)
                {
                    if (childContexts.contains(child))
                    {
                        continue;
                    }
                    if (spansMultipleFragments)
                    {
                        childContexts.emplace(child, DownContext{.fragmentId = MULTIPLE_FRAGMENTS, .parentRegion = region});
                        continue;
                    }
                    const auto childPlacement = child.getTraitSet().tryGet<PlacementTrait>();
                    const bool crossesWorker
                        = opPlacement && childPlacement && opPlacement.value()->onNode != childPlacement.value()->onNode;
                    if (crossesWorker && childOccurrences.at(child) > 1)
                    {
                        childContexts.emplace(child, DownContext{.fragmentId = MULTIPLE_FRAGMENTS, .parentRegion = region});
                    }
                    else if (crossesWorker || isAsyncOp)
                    {
                        childContexts.emplace(child, DownContext{.fragmentId = allocateFragmentId(), .parentRegion = region});
                    }
                    else
                    {
                        childContexts.emplace(child, DownContext{.fragmentId = currentFragmentId, .parentRegion = region});
                    }
                }
                return {
                    .operatorContext = OperatorContext{.region = region, .mergeIntoParent = mergeIntoParent},
                    .downContexts = std::move(childContexts)};
            }},
        DecompositionVisitor::FunctionUp{
            [this, &roots](
                const LogicalOperator& op,
                std::vector<LogicalOperator> newChildren,
                const OperatorContext& context,
                std::unordered_map<LogicalOperator, std::optional<PendingAsyncRegion>> childPendingRegions)
                -> DecompositionVisitor::UpResult
            {
                std::optional<PendingAsyncRegion> pendingRegion;
                if (newChildren.size() == 1)
                {
                    pendingRegion = std::move(childPendingRegions.at(newChildren.front()));
                }
                if (context.region.has_value() && (pendingRegion.has_value() || op.tryGetAs<AsynchronousOperator>()))
                {
                    if (!pendingRegion)
                    {
                        pendingRegion.emplace(PendingAsyncRegion{.input = std::move(newChildren.front()), .bottomUpOps = {}});
                    }
                    pendingRegion->bottomUpOps.push_back(op);
                    if (context.mergeIntoParent)
                    {
                        /// Return `op` as a placeholder child so PlanVisitor continues ascending to the absorbing parent.
                        return {op, std::move(pendingRegion)};
                    }
                    return {splitRegion(pendingRegion->bottomUpOps, std::move(pendingRegion->input), roots), std::nullopt};
                }
                INVARIANT(!pendingRegion.has_value(), "A pending async region must be flushed before reaching a non-region parent");
                return {op.withChildren(std::move(newChildren)), std::nullopt};
            }}};

    auto rewritten = visitor.apply(std::move(plan));
    const auto& survivingRoots = rewritten.getRootOperators();
    roots.insert(roots.end(), survivingRoots.begin(), survivingRoots.end());
    return rewritten.withRootOperators(roots);
}
}
